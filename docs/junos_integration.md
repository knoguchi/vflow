### Juniper MX Series routers (MX5, MX10, MX40, MX80, MX104, MX120, MX240, MX480, MX960)


Setting sampling on the interfaces like below:
```
set interfaces xe-1/0/0.0 family inet sampling input
set interfaces xe-1/0/0.0 family inet sampling output
```

Create vflow template
```
set services flow-monitoring version-ipfix template vflow flow-active-timeout 10
set services flow-monitoring version-ipfix template vflow flow-inactive-timeout 10
set services flow-monitoring version-ipfix template vflow template-refresh-rate packets 1000
set services flow-monitoring version-ipfix template vflow template-refresh-rate seconds 10
set services flow-monitoring version-ipfix template vflow option-refresh-rate packets 1000
set services flow-monitoring version-ipfix template vflow option-refresh-rate seconds 10
set services flow-monitoring version-ipfix template vflow ipv4-template
```

```
set chassis fpc 0 sampling-instance vflow
set chassis fpc 1 sampling-instance vflow

set forwarding-options sampling instance ipfix input rate 100
set forwarding-options sampling instance ipfix family inet output flow-server 192.168.0.10 port 4739
set forwarding-options sampling instance ipfix family inet output flow-server 192.168.0.10 version-ipfix template vflow
set forwarding-options sampling instance ipfix family inet output inline-jflow source-address 192.168.0.1
```

## Sampling rate

vflow does not multiply counts by the sampling rate. Each record is passed on as received, so the sampling rate must be applied downstream.

- IPFIX and NetFlow v9: the sampling interval is information element 34, `samplingInterval`. It is carried in the template, usually as an options record. Multiply a flow's byte and packet counts by it to estimate the real traffic.
- sFlow: each flow sample has a `SamplingRate` field.

Keeping the raw counts lets you choose the scaling in each consumer. A sum that has already been scaled cannot be turned back into the raw values.
