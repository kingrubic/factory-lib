# factory-lib
Rust libraries for modeling factory game components. Currently deeply a WIP. I *really* want to build a factory game simulation that can scale very hard. I think the interesting "mechanic" here is to be able to "compile" a factory segment - this incentivises modular design as well as rendering many other performance optimizations obselete or far less important. Also it's cool. 

# Design assumptions
TBH I don't really know what I'm doing. But I like the satisfactory style format that prefers splitters (Satisfactory) over inserters (Factorio, DSP). It seems like this should make scalability and optimizations easier, but who knows. So for now I'm going to have splitters/mergers and no inserters.

Where possible, prefer batching processing. This is significantly easier / possible to do if there are buffers. Note that splitters in general break this. But - if can compile segments to "remove" splitters from the equation, and later on most factories will rely on drones moving large buffers around, but with relatively high delay. (High throughput, high latency) This will allow us to greatly reduce work required to run the factory. 

# License
This project is licensed under GPL-3.0-only. See [LICENSE](LICENSE).

# Contributions
By opening a Pull Request, you agree to the CLA ([CLA.md](CLA.md)).
Commercial licensing may be available from the project owner; see [COMMERCIAL_LICENSE.md](COMMERCIAL_LICENSE.md) (informational only).
