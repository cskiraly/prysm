package segmentintegrationtest

import (
	"bytes"
	"math/rand/v2"
	"testing"
	"time"

	enginev1 "github.com/OffchainLabs/prysm/v7/proto/engine/v1"
	ethpb "github.com/OffchainLabs/prysm/v7/proto/prysm/v1alpha1"
	"github.com/OffchainLabs/prysm/v7/testing/require"
)

// The nodes' uplink and heartbeat, as the payload's path ran them on the router.
const (
	pathUpMbps    = 50
	pathHeartbeat = 700 * time.Millisecond
)

// pathEnvelope is a signed envelope with txCount incompressible transactions of txSize bytes.
func pathEnvelope(t *testing.T, txCount, txSize int) *ethpb.SignedExecutionPayloadEnvelope {
	t.Helper()
	rng := rand.New(rand.NewPCG(1, uint64(txCount)))
	txs := make([][]byte, txCount)
	for i := range txs {
		txs[i] = make([]byte, txSize)
		for j := range txs[i] {
			txs[i][j] = byte(rng.Uint32())
		}
	}
	txList, err := enginev1.NewProgressiveTransactionList(txs)
	require.NoError(t, err)
	return &ethpb.SignedExecutionPayloadEnvelope{
		Message: &ethpb.ExecutionPayloadEnvelope{
			Payload: &enginev1.ExecutionPayloadGloas{
				Transactions:  txList,
				ParentHash:    make([]byte, 32),
				FeeRecipient:  make([]byte, 20),
				StateRoot:     make([]byte, 32),
				ReceiptsRoot:  make([]byte, 32),
				LogsBloom:     make([]byte, 256),
				PrevRandao:    make([]byte, 32),
				ExtraData:     []byte{},
				BaseFeePerGas: make([]byte, 32),
				BlockHash:     make([]byte, 32),
			},
			ExecutionRequests:     &enginev1.ExecutionRequestsGloas{},
			BeaconBlockRoot:       bytes.Repeat([]byte{0xbe}, 32),
			ParentBeaconBlockRoot: make([]byte, 32),
		},
		Signature: make([]byte, 96),
	}
}
