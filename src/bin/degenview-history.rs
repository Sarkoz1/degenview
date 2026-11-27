fn main() -> Result<(), Box<dyn std::error::Error>> {
    degenview::run_history_cli(std::env::args().collect())
}
