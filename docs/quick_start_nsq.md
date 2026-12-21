# Install vFlow with NSQ - Linux

## Download and install vFlow 
### Debian Package
Build the package from source (needs Go and `dpkg-deb`), then install it:
```
git clone https://github.com/knoguchi/vflow.git
cd vflow
make dpkg
sudo dpkg -i scripts/vflow-*-amd64.deb
```
Release packages are listed at https://github.com/knoguchi/vflow/releases.

## Download NSQ
Install NSQ from https://nsq.io/deployment/installing.html.
## NSQ - start service

```
nsqd &
```

## vFlow - NSQ config
```
echo "mq-name: nsq" >> /etc/vflow/vflow.conf
```

## vFlow - start service
```
service vflow start
```

## vFlow - Load generator
```
vflow_stress -sflow-rate-limit 1 0ipfix-rate-limit 1 &
```
## Consume IPFIX topic from NSQ
```
nsq_tail --topic vflow.ipfix -nsqd-tcp-address localhost:4150
```




