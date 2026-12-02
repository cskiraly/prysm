package sync

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OffchainLabs/go-bitfield"
	mock "github.com/OffchainLabs/prysm/v7/beacon-chain/blockchain/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/core/helpers"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/core/pq"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/core/signing"
	dbtest "github.com/OffchainLabs/prysm/v7/beacon-chain/db/testing"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/operations/attestations/pqpool"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/p2p"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/startup"
	"github.com/OffchainLabs/prysm/v7/beacon-chain/state"
	state_native "github.com/OffchainLabs/prysm/v7/beacon-chain/state/state-native"
	mockSync "github.com/OffchainLabs/prysm/v7/beacon-chain/sync/initial-sync/testing"
	"github.com/OffchainLabs/prysm/v7/config/features"
	"github.com/OffchainLabs/prysm/v7/config/params"
	"github.com/OffchainLabs/prysm/v7/consensus-types/primitives"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
	"github.com/OffchainLabs/prysm/v7/validator/db/signingprotection"
	"github.com/OffchainLabs/prysm/v7/validator/xmsssigner"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"
	leanpq "leanvm.org/go"
)

// TestAggregateSegmentsOverWaggle checks publication through p2p and delivery to the receiver's PQ pool.
func TestAggregateSegmentsOverWaggle(t *testing.T) {
	aggregateSegmentConfig(t)
	cfg := params.BeaconConfig().Copy()
	cfg.SecondsPerSlot = 30
	params.OverrideBeaconConfig(cfg)
	flags := aggregateFlags()
	flags.SeacastWaggle = true
	t.Cleanup(features.InitWithReset(flags))

	const slot = primitives.Slot(1)
	block := [32]byte{0x42}
	st, signed := signedWaggleAggregate(t, slot, block)
	require.NoError(t, pq.VerifyAggregateAndProof(t.Context(), st, signed))

	clock := startup.NewClock(time.Now().Add(-cfg.SlotDuration()), [32]byte(st.GenesisValidatorsRoot()))
	waiter := startup.NewClockSynchronizer()
	require.NoError(t, waiter.SetClock(clock))
	// One database for both services and the receiver: a second open store would register its
	// metrics again.
	db := dbtest.SetupDB(t)
	newP2P := func() *p2p.Service {
		p, err := p2p.NewService(t.Context(), &p2p.Config{
			ClockWaiter:   waiter,
			DB:            db,
			LocalIP:       "127.0.0.1",
			MaxPeers:      10,
			NoDiscovery:   true,
			QueueSize:     600,
			StateNotifier: &mock.MockStateNotifier{},
		})
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, p.Stop())
			require.NoError(t, p.Host().Close())
		})
		p.Start()
		require.NoError(t, p.Status())
		return p
	}
	src, dst := newP2P(), newP2P()
	require.NoError(t, db.SaveStateSummary(t.Context(), &ethpb.StateSummary{Root: block[:], Slot: slot}))
	receiver := &Service{
		ctx: t.Context(),
		cfg: &config{
			p2p:                 dst,
			beaconDB:            db,
			chain:               &mock.ChainService{State: st, DB: db, InitSyncBlockRoots: map[[32]byte]bool{block: true}},
			initialSync:         &mockSync.Sync{},
			clock:               clock,
			attestationNotifier: &mock.SimpleNotifier{Feed: mock.NewEventFeedWrapper()},
			pqAttPool:           pqpool.New(),
		},
		blkRootToPendingAtts: make(map[[32]byte][]any),
		chainStarted:         &atomic.Bool{},
	}
	receiver.initCaches()
	receiver.chainStarted.Store(true)
	require.NoError(t, receiver.initAggregateSegmentReassembly())
	nse := params.GetNetworkScheduleEntry(clock.CurrentEpoch())
	receiver.joinSegmentWaggle(nse)
	require.NoError(t, src.JoinSegmentWaggle(nse.ForkDigest,
		func(context.Context, *ethpb.ExecutionPayloadSegment) pubsub.ValidationResult {
			return pubsub.ValidationIgnore
		},
		func(context.Context, peer.ID, *pubsub.Message) pubsub.ValidationResult {
			return pubsub.ValidationIgnore
		},
		nil,
	))

	sent, err := src.BroadcastAggregateSegments(t.Context(), signed)
	require.ErrorIs(t, err, p2p.ErrSegmentsNoPeers)
	require.Equal(t, false, sent)
	require.NoError(t, src.Host().Connect(t.Context(), peer.AddrInfo{ID: dst.PeerID(), Addrs: dst.Host().Addrs()}))
	// The binding lists a peer a moment before its node takes the link and the peer's JOIN, and a
	// publish in between reaches no peer; a retry would not send it again, the group being recorded.
	// The link is up well within a second of the connection.
	time.Sleep(time.Second)
	require.Eventually(t, func() bool {
		sent, err = src.BroadcastAggregateSegments(t.Context(), signed)
		return !errors.Is(err, p2p.ErrSegmentsNoPeers)
	}, 5*time.Second, 20*time.Millisecond, "the source's Waggle link did not come up")
	require.NoError(t, err)
	require.Equal(t, true, sent)

	var got *pqpool.Aggregate
	require.Eventually(t, func() bool {
		got, err = receiver.cfg.pqAttPool.Covering(signed.Message.Aggregate)
		return err != nil || got != nil
	}, 5*time.Second, 20*time.Millisecond, "the receiver did not deliver the rebuilt aggregate")
	require.NoError(t, err)
	require.Equal(t, true, proto.Equal(signed.Message.Aggregate, got.Att))
	require.DeepEqual(t, signed.Message.Proof, got.Proof)
}

func signedWaggleAggregate(t *testing.T, slot primitives.Slot, block [32]byte) (state.BeaconState, *ethpb.SignedAggregateAttestationAndProofPQ) {
	t.Helper()
	cfg := params.BeaconConfig()
	key, err := leanpq.XmssSecretKeyFromSeed([32]byte{0x47})
	require.NoError(t, err)
	defer key.Close()
	pubkey, err := key.PublicKey()
	require.NoError(t, err)

	validators := make([]*ethpb.ValidatorPQ, cfg.SlotsPerEpoch)
	for i := range validators {
		validators[i] = &ethpb.ValidatorPQ{PublicKey: []byte{byte(i)}, ExitEpoch: cfg.FarFutureEpoch}
	}
	mixes := make([][]byte, cfg.EpochsPerHistoricalVector)
	mixes[cfg.EpochsPerHistoricalVector-cfg.MinSeedLookahead-1] = []byte{0x47}
	window := make([]*ethpb.AggregationCommittees, cfg.SlotsPerEpoch.Mul(uint64(2+cfg.MinSeedLookahead)))
	st, err := state_native.NewUnsafe(&ethpb.BeaconStatePQ{
		Slot:        slot,
		Fork:        &ethpb.Fork{PreviousVersion: cfg.PQForkVersion, CurrentVersion: cfg.PQForkVersion},
		Validators:  validators,
		RandaoMixes: mixes,
	})
	require.NoError(t, err)
	committee, err := helpers.BeaconCommitteeFromState(t.Context(), st, slot, 0)
	require.NoError(t, err)
	require.Equal(t, 1, len(committee))
	index := committee[0]
	validator, err := st.ValidatorAtIndex(index)
	require.NoError(t, err)
	validator.PublicKey = append(make([]byte, 16), pubkey[:]...)
	require.NoError(t, st.UpdateValidatorAtIndex(index, validator))
	window[cfg.SlotsPerEpoch+slot] = &ethpb.AggregationCommittees{Committees: [][]primitives.ValidatorIndex{committee}}
	require.NoError(t, st.SetAggregationCommitteeWindow(window))

	agg := &ethpb.AttestationPQ{
		AggregationBits: bitfield.NewBitlist(1),
		CommitteeBits:   ethpb.NewCommitteeBitsPQ(),
		Data: &ethpb.AttestationData{
			Slot:            slot,
			BeaconBlockRoot: block[:],
			Source:          &ethpb.Checkpoint{Root: make([]byte, 32)},
			Target:          &ethpb.Checkpoint{Root: block[:]},
		},
	}
	agg.AggregationBits.SetBitAt(0, true)
	agg.CommitteeBits.SetBitAt(0, true)
	statements, err := pq.AttestationStatements(t.Context(), st, agg)
	require.NoError(t, err)
	vote, err := key.Sign(statements[0].Message, statements[0].LeafIndex)
	require.NoError(t, err)
	proof, err := pq.Proofs.Prove(statements, [][][]byte{{vote[:]}})
	require.NoError(t, err)
	msg := &ethpb.AggregateAttestationAndProofPQ{AggregatorIndex: index, Aggregate: agg, Proof: proof}
	domain, err := signing.Domain(st.Fork(), 0, cfg.DomainAggregateAndProof, st.GenesisValidatorsRoot())
	require.NoError(t, err)
	signingRoot, err := signing.ComputeSigningRoot(msg, domain)
	require.NoError(t, err)
	leaf, err := xmsssigner.SlotLeafIndex(slot, signingprotection.AggregateAndProof)
	require.NoError(t, err)
	sig, err := key.Sign(signingRoot, leaf)
	require.NoError(t, err)
	return st, &ethpb.SignedAggregateAttestationAndProofPQ{Message: msg, Signature: sig[:]}
}
