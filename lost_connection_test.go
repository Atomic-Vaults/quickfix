// Copyright (c) quickfixengine.org  All rights reserved.
//
// This file may be distributed under the terms of the quickfixengine.org
// license as defined by quickfixengine.org and appearing in the file
// LICENSE included in the packaging of this file.
//
// This file is provided AS IS with NO WARRANTY OF ANY KIND, INCLUDING
// THE WARRANTY OF DESIGN, MERCHANTABILITY AND FITNESS FOR A
// PARTICULAR PURPOSE.
//
// See http://www.quickfixengine.org/LICENSE for licensing information.
//
// Contact ask@quickfixengine.org if any conditions of this licensing
// are not clear to you.

package quickfix

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/quickfixgo/quickfix/config"
	"github.com/stretchr/testify/require"
)

type lostConnectionApp struct {
	logons, logouts chan struct{}
}

func (a lostConnectionApp) OnCreate(SessionID)                               {}
func (a lostConnectionApp) OnLogon(SessionID)                                { a.logons <- struct{}{} }
func (a lostConnectionApp) OnLogout(SessionID)                               { a.logouts <- struct{}{} }
func (a lostConnectionApp) ToAdmin(*Message, SessionID)                      {}
func (a lostConnectionApp) ToApp(*Message, SessionID) error                  { return nil }
func (a lostConnectionApp) FromAdmin(*Message, SessionID) MessageRejectError { return nil }
func (a lostConnectionApp) FromApp(*Message, SessionID) MessageRejectError   { return nil }

func rawFIX(seqNum int, msgType, body string) string {
	body = fmt.Sprintf("35=%s|49=PEER|56=US|34=%d|52=%s|%s", msgType, seqNum, time.Now().UTC().Format("20060102-15:04:05.000"), body)
	msg := strings.ReplaceAll(fmt.Sprintf("8=FIX.4.4|9=%d|%s", len(body), body), "|", "\x01")
	checksum := 0
	for i := 0; i < len(msg); i++ {
		checksum += int(msg[i])
	}
	return msg + fmt.Sprintf("10=%03d\x01", checksum%256)
}

// A peer that hangs up while the session is replying to it must not leave the session stuck: sends have to return, the
// application has to hear about the disconnect and the peer has to be able to log on again.
func TestSessionSurvivesPeerHangingUpDuringReplies(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	settings := NewSettings()
	settings.GlobalSettings().Set(config.SocketAcceptPort, strconv.Itoa(port))
	sessionSettings := NewSessionSettings()
	sessionSettings.Set(config.BeginString, BeginStringFIX44)
	sessionSettings.Set(config.SenderCompID, "US")
	sessionSettings.Set(config.TargetCompID, "PEER")
	sessionSettings.Set(config.ResetOnLogon, "Y")
	sessionID, err := settings.AddSession(sessionSettings)
	require.NoError(t, err)

	app := lostConnectionApp{logons: make(chan struct{}, 10), logouts: make(chan struct{}, 10)}
	acceptor, err := NewAcceptor(app, NewMemoryStoreFactory(), settings, NewNullLogFactory())
	require.NoError(t, err)
	require.NoError(t, acceptor.Start())
	stopped := make(chan struct{})
	defer func() {
		go func() {
			acceptor.Stop()
			close(stopped)
		}()
		waitFor(t, stopped, "the acceptor should stop")
	}()

	logOn := func() *net.TCPConn {
		conn, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		require.NoError(t, err)
		_, err = fmt.Fprint(conn, rawFIX(1, "A", "98=0|108=30|141=Y|"))
		require.NoError(t, err)
		waitFor(t, app.logons, "the peer should be able to log on")
		return conn.(*net.TCPConn)
	}

	for i := 0; i < 5; i++ {
		conn := logOn()
		var testRequests strings.Builder
		for seqNum := 2; seqNum < 30; seqNum++ {
			testRequests.WriteString(rawFIX(seqNum, "1", "112=hello|"))
		}
		_, err := fmt.Fprint(conn, testRequests.String())
		require.NoError(t, err)
		require.NoError(t, conn.SetLinger(0)) // close with a reset, so that our next write fails
		require.NoError(t, conn.Close())

		sent := make(chan struct{})
		go func() {
			order := NewMessage()
			order.Header.SetField(tagMsgType, FIXString("D"))
			_ = SendToTarget(order, sessionID)
			close(sent)
		}()
		waitFor(t, sent, "a send should not wait for a peer that is gone")
		waitFor(t, app.logouts, "the application should be told about the disconnect")
	}
	require.NoError(t, logOn().Close())
}

func waitFor(t *testing.T, done <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
}
