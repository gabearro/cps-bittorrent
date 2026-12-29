## Process high-water mark to the end of the transfer, including fixture
## setup. The external receiver/seed driver is a separate process. Darwin
## also reports socket sends (all protocol frames, not just PIECEs).
when defined(macosx) or defined(linux):
  from std/posix import getrusage, RUSAGE_SELF, Rusage

proc transferMetrics*(): string =
  when defined(macosx) or defined(linux):
    var usage: Rusage
    if getrusage(RUSAGE_SELF, addr usage) == 0:
      when defined(macosx):
        result = " peak_rss_bytes=" & $usage.ru_maxrss & " socket_sends=" & $usage.ru_msgsnd
      else:
        result = " peak_rss_bytes=" & $(usage.ru_maxrss.int64 * 1024)
