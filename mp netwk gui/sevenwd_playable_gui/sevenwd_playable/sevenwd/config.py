"""Protocol constants and timing parameters (RFC 7WD-1 Sections 1.3, 5, 6, 7.1, 10)."""
from dataclasses import dataclass, fields, replace

PROTOCOL_VERSION = 1
LOBBY_PORT = 7777                      # Section 7.1 default
DEFAULT_BROADCAST = "255.255.255.255"  # Section 7.1
MIN_PLAYERS = 3                        # Section 1.3
MAX_PLAYERS = 7                        # Section 1.3
STARTING_COINS = 3                     # base game: every player starts with 3 coins
DISCARD_COINS = 3                      # Section 3 / 7.9: a discard is always exactly +3 coins
MAX_DATAGRAM = 1200                    # Section 5: max total datagram size
SEND_WINDOW = 4                        # Section 6.1: max unacked messages per channel
RX_WINDOW = 64                         # receiver-side reorder buffer limit (implementation choice)
LOBBY_SENDER_ID = 0xFFFF               # Section 5/7.3 sentinel Sender Peer ID


@dataclass
class Timers:
    """Section 10 defaults (seconds). Every value is overridable (SHOULD be configurable)."""
    t_ack_delay: float = 0.050
    rto_init: float = 0.200
    rto_max: float = 3.2
    rto_min: float = 0.100          # floor for RTT-seeded RTO (implementation choice)
    retry_max: int = 6
    t_join_timeout: float = 10.0
    t_seed_timeout: float = 10.0
    t_turn_timeout: float = 8.0
    t_resource_timeout: float = 5.0
    t_score_timeout: float = 10.0
    t_lobby_announce_interval: float = 2.0
    t_lobby_stale: float = 6.0
    t_lobby_quiet: float = 3.0
    t_lobby_timeout: float = 120.0
    ping_interval: float = 10.0     # periodic PING per channel to refresh RTT; 0 disables

    def with_overrides(self, **kw) -> "Timers":
        valid = {f.name for f in fields(self)}
        bad = set(kw) - valid
        if bad:
            raise ValueError(f"unknown timer(s): {sorted(bad)}")
        return replace(self, **{k: v for k, v in kw.items() if v is not None})
