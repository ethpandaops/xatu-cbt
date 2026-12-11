# Build argument for the CBT image tag
ARG CBT_TAG=latest

# Use the ethpandaops/cbt base image
FROM ethpandaops/cbt:${CBT_TAG}

# Copy the model files to the container
COPY models /models

# Production overrides, read by CBT when its config lists them:
#   models:
#     overridesPaths:
#       - /overrides.yaml
COPY overrides.yaml /overrides.yaml

# The entrypoint is already set in the base image (/cbt)