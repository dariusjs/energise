use influx_db_client::Client;
use log::{error, info};
use reqwest::Url;
use std::env;
use std::error::Error;
use std::string::String;
use std::time::Duration;

/// Exponential-backoff bounds for connecting to InfluxDB at startup. The
/// delay starts at `RETRY_START` and doubles each failure, capped at
/// `RETRY_MAX`, so a slow-starting or briefly unreachable server is waited
/// out without hammering it.
const RETRY_START: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);

pub struct InfluxDbClient {
    pub address: String,
    pub port: String,
    pub database_name: String,
}

impl InfluxDbClient {
    pub async fn setup_database(&self) -> Result<Client, Box<dyn Error>> {
        let url = Url::parse(&format!("{}:{}", self.address, self.port))?;
        info!("influx: {}", url);
        let mut client = Client::new(url, &self.database_name);
        client.switch_database(&self.database_name);
        // Retry with exponential backoff so a slow-starting or briefly
        // unreachable InfluxDB doesn't end the program. Every failure is
        // logged so it can be surfaced; systemd restarts the binary as a
        // backstop for failures retry can't fix.
        let mut delay = RETRY_START;
        loop {
            match self.ensure_database(&client).await {
                Ok(()) => return Ok(client),
                Err(e) => {
                    error!(
                        "Cannot connect to InfluxDB at {}:{}: {} — retrying in {}s",
                        self.address,
                        self.port,
                        e,
                        delay.as_secs()
                    );
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(RETRY_MAX);
                }
            }
        }
    }

    /// Ping the server and make sure the database exists. Split out so the
    /// retry loop in `setup_database` stays readable.
    async fn ensure_database(&self, client: &Client) -> Result<(), Box<dyn Error>> {
        if !client.ping().await {
            return Err(Box::new(influx_db_client::Error::Communication(
                String::from("ping failed: InfluxDB not reachable"),
            )));
        }
        client.create_database(&self.database_name).await?;
        Ok(())
    }
}

/// Build an InfluxDbClient from the environment. Missing configuration is
/// reported as an error rather than silently defaulting, so a missing env
/// var stops the program with a clear message.
pub fn from_env() -> Result<InfluxDbClient, Box<dyn Error>> {
    Ok(InfluxDbClient {
        address: get_env_var("INFLUX_DB_ADDRESS")?,
        port: get_env_var("INFLUX_DB_PORT")?,
        database_name: get_env_var("INFLUX_DB_NAME")?,
    })
}

/// Read an environment variable, failing fast when it is missing. The
/// error message names the variable so the failure is obvious.
fn get_env_var(key: &str) -> Result<String, Box<dyn Error>> {
    match env::var(key) {
        Ok(val) => Ok(val),
        Err(_) => Err(format!("{} is not set", key).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::get_env_var;

    // env::set_var/remove_var are unsafe in edition 2024 and mutating the
    // process environment races with other tests, so this test only covers
    // the fail-fast path: a variable the test process never sets. The
    // success path is covered by running the program with the env vars set.
    #[test]
    fn get_env_var_fails_on_a_missing_variable() {
        // INFLUX_TEST_MISSING is deliberately never set, so the lookup must
        // fail with a message naming the variable rather than defaulting.
        let err = get_env_var("INFLUX_TEST_MISSING").unwrap_err();
        assert!(err.to_string() == "INFLUX_TEST_MISSING is not set");
    }
}
