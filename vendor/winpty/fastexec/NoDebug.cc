// Never connect to DebugServer. Traces can contain un-echoed user input.
#include "../src/shared/DebugClient.h"

bool isTracingEnabled() { return false; }
bool hasDebugFlag(const char *) { return false; }
void trace(const char *, ...) {}
