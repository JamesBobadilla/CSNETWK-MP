# CSNETWK MP: Networked Card-Drafting Game (Python)

A peer-to-peer multiplayer card-drafting game played over a local network, with a GUI. Peers find each other in a lobby, form a mesh, and play three Ages of card drafting with resource trading, military, scoring and chat. If a player disconnects, the remaining peers reach consensus on what to do.

## Layout

```
mp netwk gui/
  gui.py, run_peer.py               launchers
  sevenwd_playable_gui/sevenwd_playable/
    run_peer.py
    data/card_database.json         card data (also as .xlsx)
    sevenwd/                        game package
      lobby.py, mesh.py, transport.py, packet.py, bcast.py   networking
      ceremony.py, draft.py, trading.py, scoring.py, cards.py game logic
      chat.py, disconnect.py, gui.py, verbose.py, config.py   features and UI
```

## Run

Requires Python 3.

```powershell
cd "mp netwk gui"
python run_peer.py
```

Start one peer per player on the same network.
