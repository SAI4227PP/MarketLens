#[derive(Debug, Clone, Copy)]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

pub fn log(level: LogLevel, component: &str, message: &str) {
    let level_str = match level {
        LogLevel::Info => "INFO",
        LogLevel::Warn => "WARN",
        LogLevel::Error => "ERROR",
    };

    println!(
        "{{\"level\":\"{}\",\"component\":\"{}\",\"message\":\"{}\"}}",
        level_str, component, message
    );
}
