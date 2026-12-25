"""Session Manifest (Section 7 / 7.4): the roster the Lobby Phase hands to Section 7.5."""
from dataclasses import dataclass, field
from typing import List


@dataclass(frozen=True)
class PeerInfo:
    peer_id: int            # manifest peer_id, 1..k (0 and 0xFFFF reserved)
    lobby_peer_id: str      # 128-bit hex used during the lobby phase
    display_name: str
    host: str
    port: int

    @property
    def addr(self):
        return (self.host, self.port)


@dataclass
class Manifest:
    session_id: bytes       # == lobby_id (Section 7.2)
    my_peer_id: int
    peers: List[PeerInfo] = field(default_factory=list)   # all k peers, including self, by peer_id

    def others(self) -> List[PeerInfo]:
        return [p for p in self.peers if p.peer_id != self.my_peer_id]

    def get(self, peer_id: int) -> PeerInfo:
        for p in self.peers:
            if p.peer_id == peer_id:
                return p
        raise KeyError(peer_id)
