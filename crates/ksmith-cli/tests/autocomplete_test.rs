use std::process::Command;

use clap_complete::Shell;
use ksmith_cli::commands::autocomplete::generate_completions;

#[test]
fn generates_completions_for_supported_shells() {
    for (shell, expected_marker) in [
        (Shell::Bash, "_ksmith()"),
        (Shell::Zsh, "#compdef ksmith"),
        (Shell::Fish, "complete -c ksmith"),
    ] {
        let mut buf = Vec::new();
        generate_completions(shell, &mut buf).expect("generate completions");
        let script = String::from_utf8(buf).expect("valid utf-8 completion script");
        assert!(
            script.contains(expected_marker),
            "expected '{expected_marker}' in {shell} completion script"
        );
    }
}

#[test]
fn cli_autocomplete_subcommand_outputs_completion_script() {
    let binary = env!("CARGO_BIN_EXE_ksmith");
    let output = Command::new(binary)
        .args(["autocomplete", "bash"])
        .output()
        .expect("execute ksmith autocomplete bash");
    assert!(
        output.status.success(),
        "ksmith autocomplete bash failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("_ksmith()"));
    assert!(stdout.contains("topic"));
    assert!(stdout.contains("autocomplete"));
}
