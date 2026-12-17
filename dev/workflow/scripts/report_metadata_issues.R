#!/usr/bin/env rscript

library(data.table)
library(jsonlite)

if (exists("snakemake")) {
  log <- file(snakemake@log[[1]], open = "wt")
  sink(log, type = "message")
  sink(log, append = TRUE, type = "output")

  decision_log_file <- snakemake@input[["decision_log"]]
  dropped_experiments_file <- snakemake@input[["dropped_experiments"]]
  vocab_file <- snakemake@input[["vocab"]]

  rejection_counts_file <- snakemake@output[["rejection_counts"]]
  rejection_lists_dir <- snakemake@output[["rejection_lists"]]
} else {
  args <- commandArgs(trailingOnly = TRUE)

  if (length(args) < 1) {
    results_dir <- "test"
  } else {
    results_dir <- args[1]
  }

  decision_log_file <- paste(
    c("results", results_dir, "filter_packages", "decision_log.csv.gz"),
    collapse = "/"
  )
  dropped_experiments_file <- paste(
    c("results", results_dir, "transform_data", "dropped_experiments.json.gz"),
    collapse = "/"
  )
  vocab_file <- paste(
    c("src", "atol_bpa_datamapper", "config", "value_mapping_bpa_to_atol.json"),
    collapse = "/"
  )
  rejection_counts_file <- paste(
    c("results", results_dir, "filter_packages", "rejection_counts.csv.gz"),
    collapse = "/"
  )
  rejection_lists_dir <- paste(
    c("results", results_dir, "filter_packages", "rejected_package_lists"),
    collapse = "/"
  )
}

# read the config
vocab_json <- fromJSON(vocab_file, flatten = TRUE)
bpa_project_ids <- vocab_json$sample$bioplatforms_project_id

# read the dropped sample report
dropped_experiments_json <- unlist(
  fromJSON(
    dropped_experiments_file,
    flatten = TRUE
  )
)
dropped_experiments <- data.table(
  id = names(dropped_experiments_json),
  reason = dropped_experiments_json
)
setkey(dropped_experiments, id)

# read the decision log
decision_log <- fread(cmd = paste("gzip -dc", decision_log_file))
setkey(decision_log, id)

# decision
decision_plus_layout <- merge(
  decision_log,
  dropped_experiments,
  all.x = TRUE,
  all.y = FALSE
)
decision_plus_layout[
  reason == "illumina_no_layout",
  library_layout_accepted := FALSE
]
decision_plus_layout[, reason := NULL]

# analyse the number of fails per initiative
sdc <- c(
  names(
    decision_plus_layout
  )[
    endsWith(names(decision_plus_layout), "_accepted")
  ], "kept_resources"
)

# count rejections
rejection_counts <- decision_plus_layout[
  bioplatforms_project_id %in% bpa_project_ids & data_context_accepted == TRUE
][
  , lapply(.SD, `!`),
  .SDcols = sdc, by = .(id, bioplatforms_project_id)
][
  , lapply(.SD, sum),
  .SDcols = sdc, by = bioplatforms_project_id
]

setnames(
  rejection_counts,
  names(rejection_counts),
  sub("_accepted", "_rejected", names(rejection_counts))
)

# list rejected packages
decision_long <- melt(
  decision_plus_layout[
    bioplatforms_project_id %in% bpa_project_ids & data_context_accepted == TRUE
  ],
  id.vars = c("id", "scientific_name", "taxon_id", "bioplatforms_project_id"),
  measure.vars = sdc
)
decision_long[
  value == FALSE,
  reason := sub("_accepted", "_rejected", variable)
]
decision_long[
  reason == "kept_resources",
  reason := "no_kept_resources"
]
package_list <- dcast(
  decision_long[
    value == FALSE
  ],
  bioplatforms_project_id + id + scientific_name + taxon_id ~ .,
  value.var = "reason", fun.aggregate = paste, collapse = ","
)

setnames(package_list, ".", "reasons")
package_list_list <- split(
  package_list,
  by = "bioplatforms_project_id",
  keep.by = FALSE
)

# write outputs
fwrite(rejection_counts, rejection_counts_file)

if (!dir.exists(rejection_lists_dir)) {
  dir.create(rejection_lists_dir)
}

lapply(names(package_list_list), function(x) {
  fwrite(package_list_list[[x]], paste0(rejection_lists_dir, "/", x, ".csv.gz"))
})

sessionInfo()
