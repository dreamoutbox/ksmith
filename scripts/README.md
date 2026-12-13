# DEV README

alias the dev ksmith cli command instead of writing verbose one:

```shell
alias devksmith="DOCKER_HOST=tcp://localhost:2375 cargo run -p ksmith-cli --"
```

example:

```shell
devksmith init \
  --config ./dev/workspace/ksmith.toml \
  --stack-dir ./dev/workspace/ksmith-stack \
  --cert-dir ./dev/workspace/ksmith-certs \
  --cluster-name dev-cluster \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --advertise-addr 10.0.0.1 \
  --enable-auth
```
