## Exercise actual shared disk reservations and worker grants. No storage
## objects, files, background jobs or network clients are needed.
include cps/bittorrent/client

proc observe(trace: string): string =
  let words = trace.splitWhitespace()
  let header = words[0].split(':')
  let bytes = header[0] == "pending"
  let writing = header[0] == "write"
  let cap = parseInt(header[1])
  let r = newDiskResources(cacheBytes = 0, pendingBytes = cap,
    verifyWorkers = cap, writeWorkers = cap)
  let gate = if writing: r.writes else: r.hashes
  var queues: array[4, DiskQueue]
  var sizes: array[4, int]
  for i in 0 .. 3:
    # D is the web seed on A's transfer for pending pieces. Workers each
    # represent a distinct transfer, with one outstanding request apiece.
    queues[i] = if bytes and i == 3: queues[0] else: newDiskQueue(0, 0, r)

  proc grant(i: int): CpsVoidFuture =
    if bytes:
      let ticket = queues[i].tickets[i == 3]
      return if ticket == nil: nil else: ticket.ready
    if writing: queues[i].writeGrant else: queues[i].hashGrant

  proc request(i: int) =
    if bytes: discard r.reservePending(queues[i].tickets[i == 3], sizes[i])
    else: discard queues[i].takeDiskSlot(writing)

  proc retire(i: int) =
    doAssert sizes[i] > 0
    if grant(i) != nil:
      if bytes: queues[i].dropTicket(i == 3)
      else: queues[i].withdrawSlots()
    elif bytes: r.returnPending(sizes[i])
    else: gate.release()
    sizes[i] = 0

  for token in words[1 .. ^1]:
    case token[0]
    of '?':
      for i in 0 .. 3:
        if grant(i) != nil: request(i)
    of '-': retire(ord(token[1]) - ord('A'))
    else:
      let i = ord(token[0]) - ord('A')
      doAssert sizes[i] == 0
      sizes[i] = parseInt(token[1 .. ^1])
      request(i)

  let stats = r.diskResourceStats()
  let used = if bytes: stats.pendingBytes
             elif writing: stats.writing
             else: stats.verifying
  var ready = ""
  var waiting = 0
  for i, size in sizes:
    if size == 0: continue
    let token = grant(i)
    if token == nil or token.finished: ready.add(char(ord('A') + i))
    else: inc waiting
  if bytes: waiting = stats.pendingWaiters
  if ready.len == 0: ready = "-"
  result = $used & "/" & $waiting & "/" & ready
  for i in 0 .. 3:
    if sizes[i] > 0: retire(i)
  let drained = r.diskResourceStats()
  doAssert drained.pendingBytes == 0 and drained.pendingWaiters == 0
  doAssert drained.writing == 0 and drained.verifying == 0

discard getEventLoop()
for line in stdin.lines:
  echo observe(line)
