//! Short runs of the `strata-bench` binary against servers it starts itself.

use std::process::Command;

fn bench(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_strata-bench"))
        .args([
            "--duration",
            "1",
            "--warmup",
            "0",
            "--keys",
            "200",
            "-c",
            "4",
        ])
        .args(["--durability", "buffered"])
        .args(args)
        .output()
        .expect("run strata-bench");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
}

/// The requests counted on the row for `op`.
fn requests(report: &str, op: &str) -> u64 {
    let row = report
        .lines()
        .find(|line| line.starts_with(op))
        .unwrap_or_else(|| panic!("no {op} row in:\n{report}"));
    row.split_whitespace()
        .nth(1)
        .expect("count")
        .parse()
        .expect("a number")
}

#[test]
fn a_standalone_server_reports_percentiles_per_operation() {
    let report = bench(&[]);
    assert!(report.contains("p99.9"), "{report}");
    assert!(requests(&report, "get") > 0 && requests(&report, "put") > 0);
    assert_eq!(
        requests(&report, "all"),
        requests(&report, "get") + requests(&report, "put")
    );
    assert!(!report.contains("errors"), "{report}");
}

#[test]
fn a_cluster_is_loaded_through_its_leader() {
    let report = bench(&["--members", "3", "--reads", "0"]);
    assert!(report.contains("3-member cluster"), "{report}");
    assert!(report.contains("preloading 200 keys"), "{report}");
    assert!(requests(&report, "put") > 0);
    assert!(
        !report.lines().any(|line| line.starts_with("get")),
        "{report}"
    );
    assert!(!report.contains("errors"), "{report}");
}

#[test]
fn a_fixed_rate_is_kept() {
    let report = bench(&["--rate", "400"]);
    let all = requests(&report, "all");
    assert!(
        (380..=420).contains(&all),
        "{all} requests in 1 s at 400/s:\n{report}"
    );
}
