# ─────────────────────────────────────────────────────────────────────────────
# calculate_wind_features.R — the ONE wind helper file for SigfoxTagPrep &
# ExploreTinyFox.
# ─────────────────────────────────────────────────────────────────────────────
# Conventions (all functions):
#   u, v     ERA5 wind components, m/s; u = eastward, v = northward. They give
#            the direction the wind blows TO.
#   heading  bat's travel direction, DEGREES clockwise from north.
#   ws       wind support: + = tailwind, - = headwind (m/s).
#   cw       crosswind: + = wind pushes the bat to its right (m/s).
#   airspeed = |ground velocity - wind velocity| (m/s).
#
# calculate_wind_features():
#   - `units` columns (move2 output: azimuth [rad], distance [km], dt [s]) are
#     converted automatically, so radians/km can't leak into the maths.
#   - plain numeric columns need bearing_units / distance_units declared.
#   - stops if "degrees" look like radians, and warns if ground speeds
#     look like the distance/time units are off.
# Self-test: ExploreTinyFox/tests/test_wind_features.R.
# ─────────────────────────────────────────────────────────────────────────────

#' Direction the wind blows FROM, degrees clockwise from north (meteorological)
#'
#' @param u_ms Eastward wind component (m/s).
#' @param v_ms Northward wind component (m/s).
#' @return Numeric vector of wind FROM directions in `[0, 360)` degrees.
#' @export
wind_dir <- function(u_ms, v_ms) {
  (atan2(-u_ms, -v_ms) * 180 / pi) %% 360
}

#' Wind support along a travel heading
#'
#' @param u Eastward wind component (m/s).
#' @param v Northward wind component (m/s).
#' @param heading Travel direction in degrees clockwise from north.
#' @return Numeric vector of wind support (m/s; positive = tailwind).
#' @export
wind_support <- function(u, v, heading) {
  h <- heading * pi / 180
  u * sin(h) + v * cos(h)
}

#' Crosswind perpendicular to a travel heading
#'
#' @param u Eastward wind component (m/s).
#' @param v Northward wind component (m/s).
#' @param heading Travel direction in degrees clockwise from north.
#' @return Numeric vector of crosswind (m/s; positive = wind pushing animal right).
#' @export
cross_wind <- function(u, v, heading) {
  h <- heading * pi / 180
  u * cos(h) - v * sin(h)
}

#' Estimated airspeed from ground speed, wind support, and crosswind
#'
#' @param ground_speed Ground speed (m/s).
#' @param ws Wind support (m/s).
#' @param cw Crosswind (m/s).
#' @return Numeric vector of airspeed (m/s).
#' @export
airspeed <- function(ground_speed, ws, cw) {
  sqrt((ground_speed - ws)^2 + cw^2)
}

# numeric vector in `to` units: units objects are converted, plain numbers
# are multiplied by `plain_factor` (their declared unit -> `to`)
.wind_num <- function(x, to, plain_factor = 1) {
  if (inherits(x, "units")) {
    as.numeric(units::set_units(x, to, mode = "standard"))
  } else {
    as.numeric(x) * plain_factor
  }
}

#' Convert a bearing column (units or plain numeric) to heading in degrees [0, 360)
#'
#' @param bearing Numeric or `units` vector of bearings.
#' @param bearing_units Units of plain numeric bearings (`"degrees"` or `"radians"`).
#' @return Numeric vector of headings in `[0, 360)` degrees.
#' @export
wind_heading_deg <- function(bearing, bearing_units = c("degrees", "radians")) {
  bearing_units <- match.arg(bearing_units)
  if (inherits(bearing, "units")) {
    h <- .wind_num(bearing, "rad") * 180 / pi
  } else {
    h <- as.numeric(bearing)
    if (bearing_units == "radians") {
      h <- h * 180 / pi
    } else {
      ok <- h[!is.na(h)]
      if (length(ok) >= 10 && max(abs(ok)) <= 2 * pi)
        stop("Bearings declared as degrees all lie within +/-2*pi: they look ",
             "like radians (move2::mt_azimuth). Pass bearing_units = \"radians\".")
    }
  }
  h %% 360
}

#' Compute ground speed (m/s) from distance and time-difference columns
#'
#' @param distance Numeric or `units` vector of step distances.
#' @param time_diff Numeric or `units` vector of step durations.
#' @param distance_units Units of plain numeric distances (`"m"` or `"km"`).
#' @param time_diff_units Units of plain numeric durations (`"seconds"` or `"minutes"`).
#' @return Numeric vector of ground speeds (m/s).
#' @export
wind_ground_speed_ms <- function(distance, time_diff,
                                 distance_units = c("m", "km"),
                                 time_diff_units = c("seconds", "minutes")) {
  distance_units  <- match.arg(distance_units)
  time_diff_units <- match.arg(time_diff_units)
  d_m <- .wind_num(distance, "m", if (distance_units == "km") 1000 else 1)
  t_s <- .wind_num(time_diff, "s", if (time_diff_units == "minutes") 60 else 1)
  gs <- ifelse(!is.na(t_s) & t_s > 0, d_m / t_s, NA_real_)

  q <- stats::quantile(gs, 0.99, na.rm = TRUE, names = FALSE)
  if (sum(!is.na(gs)) >= 10 && !is.na(q)) {
    if (q < 0.05)
      warning("99% of ground speeds < 0.05 m/s: distance probably in km but ",
              "declared m (or time in minutes declared seconds).")
    if (q > 60)
      warning("1% of ground speeds > 60 m/s: check distance/time units ",
              "(km declared as m, or seconds declared as minutes?).")
  }
  gs
}

#' Wind speed, direction, support, crosswind and airspeed per time offset
#'
#' @param data data.frame / sf / move2 with u/v columns named
#'   \code{<u_col_base>_<offset_h>h} (e.g. \code{u100_-48h}).
#' @param u_col_base,v_col_base Base names of eastward/northward wind columns.
#' @param windsp_col_base,winddir_col_base Optional output base names.
#' @param distance_col,time_diff_col,bearing_col The movement step. Use one
#'   consistent step: all \code{_prev} (arriving step) or all forward.
#' @param offsets Numeric vector of offsets (in \code{offset_units}).
#' @param offset_units \code{"hours"} or \code{"days"}.
#' @param bearing_units,distance_units,time_diff_units Units of PLAIN numeric
#'   columns; ignored for \code{units} columns (converted automatically).
#' @param suffix Column suffix after offset hours (default \code{"h"}).
#' @param quiet Suppress messages about skipped offsets.
#' @return \code{data} plus \code{heading_deg}, \code{ground_speed_ms} and, per
#'   offset, \code{windsp*}, \code{winddir*} (FROM, deg), \code{ws*},
#'   \code{cw*}, \code{airspeed*}.
#' @export
calculate_wind_features <- function(
    data,
    u_col_base, v_col_base,
    windsp_col_base = NULL,
    winddir_col_base = NULL,
    distance_col, time_diff_col, bearing_col,
    offsets,
    offset_units = c("hours", "days"),
    time_diff_units = c("minutes", "seconds"),
    distance_units = c("m", "km"),
    bearing_units = c("degrees", "radians"),
    suffix = "h",
    quiet = FALSE
) {
  offset_units    <- match.arg(offset_units)
  time_diff_units <- match.arg(time_diff_units)
  distance_units  <- match.arg(distance_units)
  bearing_units   <- match.arg(bearing_units)

  miss <- setdiff(c(distance_col, time_diff_col, bearing_col), names(data))
  if (length(miss)) stop("Missing column(s): ", paste(miss, collapse = ", "))

  offsets_h <- if (offset_units == "days") as.integer(offsets * 24) else as.integer(offsets)
  elevation <- regmatches(v_col_base, regexpr("[0-9]+$", v_col_base))
  if (!length(elevation)) elevation <- ""
  if (is.null(windsp_col_base))  windsp_col_base  <- paste0("windsp", elevation)
  if (is.null(winddir_col_base)) winddir_col_base <- paste0("winddir", elevation)
  env_name <- function(base, off_h) paste0(base, "_", off_h, suffix)

  heading <- wind_heading_deg(data[[bearing_col]], bearing_units)
  gs      <- wind_ground_speed_ms(data[[distance_col]], data[[time_diff_col]],
                                  distance_units, time_diff_units)
  data$heading_deg     <- heading
  data$ground_speed_ms <- gs

  for (off_h in offsets_h) {
    u_name <- env_name(u_col_base, off_h)
    v_name <- env_name(v_col_base, off_h)
    if (!(u_name %in% names(data)) || !(v_name %in% names(data))) {
      if (!quiet) message("Skipping offset ", off_h, "h (missing: ",
                          paste(setdiff(c(u_name, v_name), names(data)), collapse = ", "), ")")
      next
    }
    u <- as.numeric(data[[u_name]])
    v <- as.numeric(data[[v_name]])
    spd <- sqrt(u^2 + v^2)
    ws  <- wind_support(u, v, heading)
    cw  <- cross_wind(u, v, heading)

    # ws/cw are a rotation of (u, v): their magnitude must equal wind speed
    bad <- which(abs(sqrt(ws^2 + cw^2) - spd) > 1e-6)
    if (length(bad)) stop("wind decomposition check failed on ", length(bad), " rows")

    data[[env_name(windsp_col_base, off_h)]]               <- spd
    data[[env_name(winddir_col_base, off_h)]]              <- wind_dir(u, v)
    data[[env_name(paste0("ws", elevation), off_h)]]       <- ws
    data[[env_name(paste0("cw", elevation), off_h)]]       <- cw
    data[[env_name(paste0("airspeed", elevation), off_h)]] <- airspeed(gs, ws, cw)
  }
  data
}

#' Print sanity numbers and save a check plot for one level / offset
#'
#' Expect: heading spread over 0-360 (not bunched near 0-6), ground speed
#' mostly 0-15 m/s on migration steps, |ws| <= wind speed, airspeed roughly
#' 5-15 m/s for flying steps and close to wind speed for ~0 ground speed.
#' @param data Data frame / move2 containing wind feature columns.
#' @param level Wind level string, e.g. \code{"10"} or \code{"100"}.
#' @param offset Offset suffix string, e.g. \code{"0h"}, \code{"seg"}, or \code{"leg"}.
#' @param min_gs_ms Only steps faster than this enter the airspeed plots
#'   (stationary steps make airspeed == wind speed, which hides problems).
#' @param out_file Optional PNG path to save diagnostic plots.
#' @param title Optional plot title.
#' @export
wind_feature_check <- function(data, level = "100", offset = "0h",
                               min_gs_ms = 1, out_file = NULL, title = NULL) {
  ws_c <- paste0("ws", level, "_", offset)
  cw_c <- paste0("cw", level, "_", offset)
  as_c <- paste0("airspeed", level, "_", offset)
  sp_c <- paste0("windsp", level, "_", offset)
  need <- c("heading_deg", "ground_speed_ms", ws_c, cw_c, as_c, sp_c)
  miss <- setdiff(need, names(data))
  if (length(miss)) stop("wind_feature_check: missing ", paste(miss, collapse = ", "))

  d <- as.data.frame(data)[, need]
  names(d) <- c("heading_deg", "ground_speed_ms", "ws", "cw", "airspeed", "windsp")
  d <- d[stats::complete.cases(d), ]

  cat("\nWind feature check (", level, " m, offset ", offset, "): ", nrow(d),
      " complete rows\n", sep = "")
  print(summary(d))
  cat("Share |ws| > wind speed (must be 0): ", mean(abs(d$ws) > d$windsp + 1e-6), "\n")
  cat("Share heading within 0-6.3 deg (radians leak if ~1): ",
      round(mean(d$heading_deg <= 2 * pi), 3), "\n")
  mov <- d[d$ground_speed_ms > min_gs_ms, ]
  cat("Moving steps (ground speed > ", min_gs_ms, " m/s): ", nrow(mov),
      "; median airspeed ", round(stats::median(mov$airspeed), 2), " m/s\n", sep = "")

  if (!requireNamespace("ggplot2", quietly = TRUE)) return(invisible(d))
  long <- rbind(
    data.frame(panel = "heading (deg)",                          value = d$heading_deg),
    data.frame(panel = "ground speed (m/s)",                      value = d$ground_speed_ms),
    data.frame(panel = "wind support (m/s, + tail)",              value = d$ws),
    data.frame(panel = "crosswind (m/s)",                         value = d$cw),
    data.frame(panel = paste0("airspeed, gs > ", min_gs_ms, " (m/s)"), value = mov$airspeed)
  )
  p <- ggplot2::ggplot(long, ggplot2::aes(value)) +
    ggplot2::geom_histogram(bins = 60) +
    ggplot2::facet_wrap(~panel, scales = "free") +
    ggplot2::labs(title = title %||% paste0("Wind features ", level, " m, ", offset),
                  x = NULL, y = "rows") +
    ggplot2::theme_minimal()
  p2 <- ggplot2::ggplot(mov, ggplot2::aes(ws, ground_speed_ms)) +
    ggplot2::geom_point(alpha = 0.2, size = 0.6) +
    ggplot2::geom_abline(slope = 1, intercept = stats::median(mov$airspeed),
                         linetype = 2, colour = "red") +
    ggplot2::labs(title = "Ground speed vs wind support (moving steps)",
                  subtitle = "dashed: ground speed = median airspeed + ws",
                  x = "wind support (m/s)", y = "ground speed (m/s)") +
    ggplot2::theme_minimal()
  if (!is.null(out_file)) {
    dir.create(dirname(out_file), showWarnings = FALSE, recursive = TRUE)
    ggplot2::ggsave(out_file, p, width = 9, height = 6, dpi = 120)
    ggplot2::ggsave(sub("(\\.[a-z]+)$", "_gs_vs_ws\\1", out_file), p2,
                    width = 6, height = 5, dpi = 120)
  }
  invisible(list(hist = p, scatter = p2, data = d))
}
