# syntax=docker/dockerfile:1.7
# =============================================================================
# Arthala ID — by Robit Al Hazmi
# Thin Grafana Alloy wrapper image (100m Coolify VPS memory cap)
# Bakes `config.alloy` into the image to avoid fragile host bind mounts during
# Coolify Git-backed Docker Compose deployments.
# =============================================================================
FROM grafana/alloy:v1.23.0

COPY config.alloy /etc/alloy/config.alloy
