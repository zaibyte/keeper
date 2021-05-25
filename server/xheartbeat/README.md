XHeartbeat
===

xheartbeat provides the abilities of heartbeat supports for Keeper server.

There are two types of heartbeat:

1. ZBuf heartbeat 

2. Extent heartbeat

Both of these two types of heartbeat have their own major responsibility.

## ZBuf heartbeat

ZBuf heartbeat cares topology more:

1. Reporting physical devices ID, count, basic state

2. Reporting devices' accessible network address

Topology won't be changed frequently, the normal GRPC req/resp model is being used.

## Extent heartbeat

Extent heartbeat cares logical states more:

It's built upon logical concept: extent.

Keeping reporting extents' states, avail capacities, clone jobs processes etc.

We want to know the timely information of extents, the stream GRPC model is being used.

## Thanks

[TiKV/PD](https://github.com/tikv/pd) has shown their practice on heartbeat.

What we should do is similar with theirs. It's not a bad idea that copying & pasting their logic. 