#!/usr/bin/env python3


from atol_bpa_datamapper.arg_parser import get_config_filepath


rule flatten_mapping_output:
    input:
        mapped=Path(result_path, "mapped.jsonl.gz"),
    output:
        mapped_packages=Path(result_path, "map_metadata", "mapped_packages.csv.gz"),
        mapped_resources=Path(result_path, "map_metadata", "mapped_resources.csv.gz"),
    log:
        Path(result_path, "logs", "flatten_mapping_output.log"),
    container:
        "docker://ghcr.io/tomharrop/r-containers:r2u_24.04_cv1"
    script:
        "../scripts/flatten_mapping_output.R"


rule report_metadata_issues:
    input:
        decision_log=Path(result_path, "filter_packages", "decision_log.csv.gz"),
        dropped_experiments=Path(
            result_path, "transform_data", "dropped_experiments.json.gz"
        ),
        vocab=get_config_filepath("value_mapping_bpa_to_atol.json"),
    output:
        rejection_counts=Path(result_path, "filter_packages", "rejection_counts.csv.gz"),
        rejection_lists=directory(
            Path(result_path, "filter_packages", "rejected_package_lists")
        ),
    log:
        Path(result_path, "logs", "report_metadata_issues.log"),
    container:
        "docker://ghcr.io/tomharrop/r-containers:r2u_24.04_cv1"
    script:
        "../scripts/report_metadata_issues.R"


rule analyse_decision_log:
    input:
        decision_log=Path(result_path, "filter_packages", "decision_log.csv.gz"),
    output:
        failed_counts=Path(result_path, "filter_packages", "failed_counts.csv"),
        single_fails=Path(result_path, "filter_packages", "single_fail_values.csv"),
    log:
        Path(result_path, "logs", "analyse_decision_log.log"),
    container:
        "docker://ghcr.io/tomharrop/r-containers:r2u_24.04_cv1"
    script:
        "../scripts/analyse_decision_log.R"


rule analysis_target:
    input:
        rules.analyse_decision_log.output,
        rules.flatten_mapping_output.output,
        rules.report_metadata_issues.output,
