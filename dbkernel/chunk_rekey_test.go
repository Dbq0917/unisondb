package dbkernel

import (
	"bytes"
	"context"
	"testing"

	"github.com/ankur-anand/unisondb/internal/keycodec"
	"github.com/ankur-anand/unisondb/schemas/logrecord"
	"github.com/stretchr/testify/require"
)

func TestChunkedTxnKeyChangeMovesAllChunks(t *testing.T) {
	for _, backend := range []DBEngine{BoltDBEngine, LMDBEngine} {
		t.Run(string(backend), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			namespace := "chunked-rekey-" + string(backend)

			conf := NewDefaultEngineConfig()
			conf.DBEngine = backend
			conf.BtreeConfig.Namespace = namespace

			engine, err := NewStorageEngine(dir, namespace, conf)
			require.NoError(t, err)
			t.Cleanup(func() {
				_ = engine.Close(ctx)
			})

			oldKey := []byte("rekey-old")
			newKey := []byte("rekey-new")
			thirdKey := []byte("rekey-third")
			chunks := [][]byte{
				[]byte("old-chunk-1|"),
				[]byte("old-chunk-2|"),
				[]byte("new-chunk-1|"),
				[]byte("new-chunk-2"),
			}
			want := bytes.Join(chunks, nil)

			txn, err := engine.NewTransaction(logrecord.LogOperationTypeInsert, logrecord.LogEntryTypeChunked)
			require.NoError(t, err)
			require.NoError(t, txn.AppendKVTxn(oldKey, chunks[0]))
			require.NoError(t, txn.AppendKVTxn(oldKey, chunks[1]))

			_, err = engine.GetLOB(oldKey)
			require.ErrorIs(t, err, ErrKeyNotFound)

			require.NoError(t, txn.AppendKVTxn(newKey, chunks[2]))
			require.NoError(t, txn.AppendKVTxn(newKey, chunks[3]))
			require.NoError(t, txn.Commit())

			requireTxnLOBValue(t, engine, newKey, want)
			_, err = engine.GetLOB(oldKey)
			require.ErrorIs(t, err, ErrKeyNotFound)

			limitTxn, err := engine.NewTransaction(logrecord.LogOperationTypeInsert, logrecord.LogEntryTypeChunked)
			require.NoError(t, err)
			require.NoError(t, limitTxn.AppendKVTxn([]byte("limit-old"), chunks[0]))
			require.NoError(t, limitTxn.AppendKVTxn([]byte("limit-new"), chunks[1]))
			err = limitTxn.AppendKVTxn(thirdKey, chunks[2])
			require.ErrorIs(t, err, ErrKeyChangedForChunkedType)
			require.ErrorIs(t, limitTxn.Commit(), ErrKeyChangedForChunkedType)

			_, err = engine.GetLOB([]byte("limit-old"))
			require.ErrorIs(t, err, ErrKeyNotFound)
			_, err = engine.GetLOB([]byte("limit-new"))
			require.ErrorIs(t, err, ErrKeyNotFound)

			engine.rotateMemTableNoFlush()
			engine.handleFlush(ctx)

			newMetaKey := keycodec.KeyBlobChunk(newKey, 0)
			storedChunks, err := engine.dataStore.GetLOBChunks(newMetaKey)
			require.NoError(t, err)
			require.Len(t, storedChunks, len(chunks))

			_, err = engine.dataStore.GetLOBChunks(keycodec.KeyBlobChunk(oldKey, 0))
			require.ErrorIs(t, err, ErrKeyNotFound)

			require.NoError(t, engine.Close(ctx))
			engine, err = NewStorageEngine(dir, namespace, conf)
			require.NoError(t, err)

			requireTxnLOBValue(t, engine, newKey, want)
			_, err = engine.GetLOB(oldKey)
			require.ErrorIs(t, err, ErrKeyNotFound)
			_, err = engine.GetLOB([]byte("limit-old"))
			require.ErrorIs(t, err, ErrKeyNotFound)
			_, err = engine.GetLOB([]byte("limit-new"))
			require.ErrorIs(t, err, ErrKeyNotFound)

			storedChunks, err = engine.dataStore.GetLOBChunks(newMetaKey)
			require.NoError(t, err)
			require.Len(t, storedChunks, len(chunks))
		})
	}
}
