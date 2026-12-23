## Pick 500 consecutive pieces from a large resumed download.
## This measures only the scheduler, excluding HTTP, hashing and disk I/O.
include cps/bittorrent/client
import std/monotimes

const
  total = 100_000
  first = 95_000
  picks = 500
let info = TorrentInfo(name: "demo", pieceLength: BlockSize,
  totalLength: total * BlockSize, pieces: newString(total * 20),
  files: @[FileEntry(path: "data", length: total * BlockSize)])
let client = newTorrentClient(TorrentMetainfo(info: info))
for i in 0 ..< first:
  client.pieceMgr.pieces[i].state = psVerified
for choice in ["normal", "sequential"]:
  for trial in 1..3:
    for i in first ..< first + picks:
      client.pieceMgr.pieces[i].state = psEmpty
    client.configureFiles(@[choice])
    let start = getMonoTime()
    for i in first ..< first + picks:
      let selected = client.reserveWebPiece()
      doAssert selected == i
      client.pieceMgr.pieces[selected].state = psVerified
    echo choice, ", 500 selections after 95000 verified pieces: ",
      (getMonoTime() - start).inMicroseconds, " us"
