package segmentgossip

// MaxIHaveMessages replaces gossipsub's per-heartbeat IHAVE flood limit while segments are on
// gossipsub: SEACAST's MAX_IHAVE_MESSAGES (4096 frames a heartbeat; its MAX_IHAVE_LENGTH, 5000 ids,
// is gossipsub's default already). The node offers, asks and tells what it holds in the control
// fields of many small RPCs, against a stock limit of 10 sized for heartbeat gossip. The node on
// Waggle takes it as its own limit.
//
// The parameter is router-wide: the router counts each RPC of a peer that has control fields, on
// whatever topics, and over the limit it ignores that peer's IHAVEs on ordinary topics until the next
// heartbeat. So while segments are on gossipsub, ordinary topics accept far more IHAVEs than stock
// does.
const MaxIHaveMessages = 4096
