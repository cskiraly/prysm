package p2p

import (
	"testing"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
)

// TestSeacastForkGuard compiles only against the go-libp2p-pubsub with router hooks, vendored in
// third_party/go-libp2p-pubsub and selected by go.mod's replace. It names what that copy has and
// upstream lacks: the option that installs the hooks SEACAST's driver runs on. It fails if the
// replace is lost.
func TestSeacastForkGuard(t *testing.T) {
	var opt func(pubsub.RouterHooks) pubsub.Option = pubsub.WithRouterHooks
	if opt == nil {
		t.Fatal("no router hooks option")
	}
}
