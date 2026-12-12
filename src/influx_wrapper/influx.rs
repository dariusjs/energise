use influx_db_client::Client;
use log::{error, info};
use reqwest::Url;
use std::env;
use std::error::Error;
use std::string::String;
use std::time::{Duration, Instant};

/// Exponential-backoff bounds for connecting to InfluxDB at startup. The
/// delay starts at `RETRY_START` and doubles each failure, capped at
/// `RETRY_MAX`, so a slow-starting or briefly unreachable server is waited
/// out without hammering it.
const RETRY_START: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);

/// Total time budget for the startup connection retries. Retrying forever
/// keeps the process alive but collecting nothing, and the heartbeat file
/// is only seeded once the connection succeeds — so a watchdog has nothing
/// to see. Exiting non-zero once the budget is exhausted lets systemd's
/// `Restart=on-failure` take over with a fresh process.
const SETUP_RETRY_BUDGET: Duration = Duration::from_secs(10 * 60);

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
        // logged so it can be surfaced. The retries are bounded by
        // `SETUP_RETRY_BUDGET`: once exhausted, this returns `Err` so the
        // process exits non-zero and systemd's `Restart=on-failure` starts a
        // fresh process instead of this one sitting stuck forever.
        let mut delay = RETRY_START;
        let started = Instant::now();
        let mut attempts: u32 = 0;
        loop {
            attempts += 1;
            match self.ensure_database(&client).await {
                Ok(()) => return Ok(client),
                Err(e) => {
                    let elapsed = started.elapsed();
                    if retry_budget_exhausted(elapsed, SETUP_RETRY_BUDGET) {
                        error!(
                            "Cannot connect to InfluxDB at {}:{}: {} — retry budget of {}s exhausted after {} attempts; giving up so systemd can restart",
                            self.address,
                            self.port,
                            e,
                            SETUP_RETRY_BUDGET.as_secs(),
                            attempts
                        );
                        return Err(format!(
                            "InfluxDB at {}:{} unreachable after {} attempts over {}s: {}",
                            self.address,
                            self.port,
                            attempts,
                            elapsed.as_secs(),
                            e
                        )
                        .into());
                    }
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

/// Whether the startup retry budget has run out. Extracted as a small
/// pure function so the boundary is unit-testable without injecting a clock
/// or spinning a real retry loop.
fn retry_budget_exhausted(elapsed: Duration, budget: Duration) -> bool {
    elapsed >= budget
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
    use super::{get_env_var, retry_budget_exhausted};
    use std::time::Duration;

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

    #[test]
    fn retry_budget_trips_once_exhausted() {
        let budget = Duration::from_secs(600);
        assert!(!retry_budget_exhausted(Duration::from_secs(0), budget));
        assert!(!retry_budget_exhausted(Duration::from_secs(359), budget));
        // Trips exactly at the budget, and well past it.
        assert!(retry_budget_exhausted(Duration::from_secs(600), budget));
        assert!(retry_budget_exhausted(Duration::from_secs(3600), budget));
    }
}
