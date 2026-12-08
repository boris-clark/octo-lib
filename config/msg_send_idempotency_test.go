package config

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMsgSendReqOutboundSerializationPreservesAndOmitsClientMsgNo(t *testing.T) {
	t.Run("explicit client_msg_no is serialized verbatim", func(t *testing.T) {
		var captured map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, "/message/send", r.URL.Path)
			raw, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(raw, &captured))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"data":{"message_id":9001,"message_seq":7,"client_msg_no":"caller-key-1"}}`))
		}))
		defer srv.Close()

		cfg := New()
		cfg.WuKongIM.APIURL = srv.URL
		ctx := NewContext(cfg)

		resp, err := ctx.SendMessageWithResult(&MsgSendReq{
			ClientMsgNo: "caller-key-1",
			FromUID:     "u-alice",
			ChannelID:   "g-100",
			ChannelType: 2,
			Payload:     []byte(`{"type":1,"content":"hello"}`),
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, int64(9001), resp.MessageID)
		assert.Equal(t, uint32(7), resp.MessageSeq)
		assert.Equal(t, "caller-key-1", resp.ClientMsgNo)
		assert.Equal(t, "caller-key-1", captured["client_msg_no"])
	})

	t.Run("empty client_msg_no is omitted for legacy one-shot callers", func(t *testing.T) {
		var captured map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(raw, &captured))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"data":{"message_id":9002,"message_seq":8,"client_msg_no":"srv-gen-0"}}`))
		}))
		defer srv.Close()

		cfg := New()
		cfg.WuKongIM.APIURL = srv.URL
		ctx := NewContext(cfg)

		resp, err := ctx.SendMessageWithResult(&MsgSendReq{
			FromUID:     "u-alice",
			ChannelID:   "g-100",
			ChannelType: 2,
			Payload:     []byte(`{"type":1,"content":"hello"}`),
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		_, present := captured["client_msg_no"]
		assert.False(t, present, "legacy empty ClientMsgNo must be omitted from wire JSON")
	})

	t.Run("NewPersonalMsgSendReq propagates ClientMsgNo", func(t *testing.T) {
		req := NewPersonalMsgSendReq("u-bob", "u-alice", map[string]any{"type": 1, "content": "dm"}, "space-1", PersonalMsgOptions{
			ClientMsgNo: "dm-key-42",
		})
		assert.Equal(t, "dm-key-42", req.ClientMsgNo)
	})
}

func TestSendMessageErrorClassification(t *testing.T) {
	cases := []struct {
		name         string
		status       int
		body         string
		wantConflict bool
		wantInvalid  bool
		wantPreProp  bool
		wantUnknown  bool
		wantCommit   bool
		wantMsgID    int64
		wantMsgSeq   uint32
		wantKey      string
	}{
		{
			name:         "400 message_conflict",
			status:       http.StatusBadRequest,
			body:         `{"status":400,"error_code":"message_conflict","msg":"client_msg_no already used for different message content"}`,
			wantConflict: true,
		},
		{
			name:        "400 invalid_client_msg_no",
			status:      http.StatusBadRequest,
			body:        `{"status":400,"error_code":"invalid_client_msg_no","msg":"client_msg_no cannot be empty"}`,
			wantInvalid: true,
		},
		{
			name:        "503 pre_proposal_rejected",
			status:      http.StatusServiceUnavailable,
			body:        `{"status":503,"error_code":"pre_proposal_rejected","send_outcome":"pre_proposal_rejected","msg":"backpressure","client_msg_no":"k-pre","client_msg_no_generated":false}`,
			wantPreProp: true,
			wantKey:     "k-pre",
		},
		{
			name:        "503 outcome_unknown",
			status:      http.StatusServiceUnavailable,
			body:        `{"status":503,"error_code":"outcome_unknown","send_outcome":"outcome_unknown","msg":"channel send outcome unknown","client_msg_no":"k-unk","client_msg_no_generated":false}`,
			wantUnknown: true,
			wantKey:     "k-unk",
		},
		{
			name:       "503 committed_dispatch_unavailable carries canonical IDs",
			status:     http.StatusServiceUnavailable,
			body:       `{"status":503,"error_code":"committed_dispatch_unavailable","send_outcome":"committed_dispatch_unavailable","msg":"committed_dispatch_unavailable","client_msg_no":"k-com","client_msg_no_generated":false,"message_id":777111,"message_seq":19}`,
			wantCommit: true,
			wantMsgID:  777111,
			wantMsgSeq: 19,
			wantKey:    "k-com",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			cfg := New()
			cfg.WuKongIM.APIURL = srv.URL
			ctx := NewContext(cfg)

			_, err := ctx.SendMessageWithResult(&MsgSendReq{
				ClientMsgNo: "test-k",
				FromUID:     "alice",
				ChannelID:   "g1",
				ChannelType: 2,
				Payload:     []byte(`{"type":1}`),
			})
			require.Error(t, err)
			assert.Equal(t, tc.wantConflict, IsIMSendConflict(err))
			assert.Equal(t, tc.wantInvalid, IsIMSendInvalidClientMsgNo(err))
			assert.Equal(t, tc.wantPreProp, IsIMSendPreProposalRejected(err))
			assert.Equal(t, tc.wantUnknown, IsIMSendOutcomeUnknown(err))
			assert.Equal(t, tc.wantCommit, IsIMSendCommittedDispatchUnavailable(err))

			imErr, ok := AsIMSendError(err)
			require.True(t, ok)
			assert.Equal(t, tc.wantKey, imErr.ClientMsgNo)
			assert.Equal(t, tc.wantMsgID, imErr.MessageID)
			assert.Equal(t, tc.wantMsgSeq, imErr.MessageSeq)
		})
	}
}
