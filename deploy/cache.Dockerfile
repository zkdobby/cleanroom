# The cleanroom-cache host service: one static program. Each worker runs it beside its machines.
FROM scratch
COPY bin/cleanroom-cache /cleanroom-cache
ENTRYPOINT ["/cleanroom-cache"]
