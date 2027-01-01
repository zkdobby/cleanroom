# The cleanroom-runner guest service: one static program. Init runs it inside each build machine.
FROM scratch
COPY bin/cleanroom-runner /cleanroom-runner
ENTRYPOINT ["/cleanroom-runner"]
