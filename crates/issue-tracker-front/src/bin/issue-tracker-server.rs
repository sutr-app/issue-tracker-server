use dotenvy::dotenv;
use issue_tracker_app::server::{ServerSettings, check_config};
use issue_tracker_front::FrontModule;

// One line: main reports it through the Debug form of its error, which would
// print a line break as `\n`.
const USAGE: &str = "usage: issue-tracker-server --config <path> | --check-config <path>";

enum Invocation {
    Version,
    CheckConfig { config: String },
    Serve { config: String },
    Invalid,
}

impl Invocation {
    fn parse(arguments: impl Iterator<Item = String>) -> Self {
        let arguments = arguments.collect::<Vec<_>>();
        match arguments.as_slice() {
            [flag] if flag == "--version" => Self::Version,
            [flag, config] if flag == "--check-config" => Self::CheckConfig {
                config: config.clone(),
            },
            [flag, config] if flag == "--config" => Self::Serve {
                config: config.clone(),
            },
            _ => Self::Invalid,
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), String> {
    // Answered before .env and tracing, so that checking the version of a
    // downloaded binary, or a configuration before every save, never creates
    // log files in the working directory.
    let invocation = match Invocation::parse(std::env::args().skip(1)) {
        Invocation::Version => {
            println!("issue-tracker-server {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Invocation::CheckConfig { config } => {
            if let Err(error) = check_config(config) {
                eprintln!("{error}");
                std::process::exit(1);
            }
            println!("ok");
            return Ok(());
        }
        invocation => invocation,
    };

    // Usage errors are reported only after logging is configured, so they
    // reach the configured log outputs too.
    dotenv().ok();
    command_utils::util::tracing::init_from_env_and_filename("issue-tracker-server", "log")
        .await
        .map_err(|error| error.to_string())?;

    let result = match invocation {
        Invocation::Serve { config } => serve(config).await,
        _ => Err(USAGE.into()),
    };

    command_utils::util::tracing::shutdown_tracer_provider();
    result
}

async fn serve(config: String) -> Result<(), String> {
    FrontModule::new(ServerSettings::load(config)?)?
        .serve()
        .await
}
