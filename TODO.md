This branch holds the last known state / ideas for the execution of the "run forward multiple ticks" idea.

It's unclear whether this is worth the effort / change to game design to have it work correctly.

The issue I'm noticing is: splitters, they can't fast forward beyond the capacity of the destination buffer. Likewise is true for the source buffer being empty. This then requires the buffers to be half full for optimal fast forward logic. I can't seem to think of a reasonable way to "keep" a buffer exactly half full without extremely weird workarounds. (slightly delay by 1 tick if > half?) 

Best to park this here for now and move on.