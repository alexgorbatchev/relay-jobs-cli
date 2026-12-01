fn main() {
    std::process::exit(relay_jobs::cli::main(std::env::args_os().skip(1)));
}
