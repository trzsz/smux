// MIT License
//
// Copyright (c) 2016-2017 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package smux

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"
)

const kTestPayloadSize = 10 * 1024 * 1024 // 10 MB

func makePayload(ch byte, count int) []byte {
	b := make([]byte, count)
	for i := range b {
		b[i] = ch
	}
	return b
}

func readFull(r io.Reader, ch byte, count int) error {
	buf := make([]byte, 32*1024)
	var total int

	for total < count {
		m := count - total
		if m > len(buf) {
			m = len(buf)
		}
		n, err := r.Read(buf[:m])
		if err != nil {
			return fmt.Errorf("read failed after %d bytes: %v", total, err)
		}
		for i := 0; i < n; i++ {
			if buf[i] != ch {
				return fmt.Errorf("unexpected byte: got %q want %q", buf[i], ch)
			}
		}
		total += n
	}

	if total != count {
		return fmt.Errorf("short read: got %d want %d", total, count)
	}

	return nil
}

func getSmuxStreamPairV2() (*Stream, *Stream, error) {
	c1, c2, err := getTCPConnectionPair()
	if err != nil {
		return nil, nil, err
	}

	config := &Config{
		Version:           2,
		KeepAliveInterval: 10 * time.Second,
		KeepAliveTimeout:  30 * time.Second,
		MaxFrameSize:      32768,
		MaxReceiveBuffer:  4194304,
		MaxStreamBuffer:   65536,
	}

	s, err := Server(c2, config)
	if err != nil {
		return nil, nil, err
	}
	c, err := Client(c1, config)
	if err != nil {
		return nil, nil, err
	}
	var ss *Stream
	done := make(chan error)
	go func() {
		var rerr error
		ss, rerr = s.AcceptStream()
		done <- rerr
		close(done)
	}()
	cs, err := c.OpenStream()
	if err != nil {
		return nil, nil, err
	}
	err = <-done
	if err != nil {
		return nil, nil, err
	}

	return cs, ss, nil
}

func TestClientCloseRead(t *testing.T) {
	cli, svr, err := getSmuxStreamPairV2()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cli.Close(); err != nil {
			t.Fatalf("Client Close failed: %v", err)
		}
	}()
	defer func() {
		if err := svr.Close(); err != nil {
			t.Fatalf("Server Close failed: %v", err)
		}
	}()

	sigPeer := make(chan struct{})
	cliDone := make(chan struct{})
	svrDone := make(chan struct{})

	// Client goroutine
	go func() {
		defer close(cliDone)

		// 1) Write data to server
		if _, err := cli.Write(makePayload('A', kTestPayloadSize)); err != nil {
			t.Errorf("client write failed: %v", err)
			return
		}

		// 2) Read data from server
		if err := readFull(cli, 'B', kTestPayloadSize-50000); err != nil {
			t.Errorf("client read failed: %v", err)
			return
		}

		// 3) Client closes read side
		if err := cli.CloseRead(); err != nil {
			t.Errorf("client CloseRead failed: %v", err)
			return
		}
		close(sigPeer)

		// 4) Client read must return EOF
		n, err := cli.Read(make([]byte, 1))
		if n != 0 || err != io.EOF {
			t.Errorf("client read after CloseRead should return EOF, got n=%d err=%v", n, err)
			return
		}

		// 5) Client can still write
		if _, err := cli.Write(makePayload('X', kTestPayloadSize)); err != nil {
			t.Errorf("client write after CloseRead failed: %v", err)
			return
		}
	}()

	// Server goroutine
	go func() {
		defer close(svrDone)

		// 1) Read data from client
		if err := readFull(svr, 'A', kTestPayloadSize); err != nil {
			t.Errorf("server read from client failed: %v", err)
			return
		}

		// 2) Write data to client
		if _, err := svr.Write(makePayload('B', kTestPayloadSize)); err != nil {
			t.Errorf("client write failed: %v", err)
			return
		}

		<-sigPeer

		// 3) Server write must eventually fail after client CloseRead
		var writeErr error
		for i := 0; i < 10; i++ {
			if _, err := svr.Write([]byte("Y")); err != nil {
				writeErr = err
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if writeErr == nil {
			t.Errorf("server write should eventually fail after client CloseRead")
			return
		}

		// 4) Read data written by client after CloseRead
		if err := readFull(svr, 'X', kTestPayloadSize); err != nil {
			t.Errorf("server read after client CloseRead failed: %v", err)
			return
		}
	}()

	// Wait for both client and server goroutines to finish
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	select {
	case <-cliDone:
	case <-ctx.Done():
		t.Fatal("client timed out")
	}

	select {
	case <-svrDone:
	case <-ctx.Done():
		t.Fatal("server timed out")
	}
}

func TestClientCloseWrite(t *testing.T) {
	cli, svr, err := getSmuxStreamPairV2()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cli.Close(); err != nil {
			t.Fatalf("Client Close failed: %v", err)
		}
	}()
	defer func() {
		if err := svr.Close(); err != nil {
			t.Fatalf("Server Close failed: %v", err)
		}
	}()

	sigPeer := make(chan struct{})
	cliDone := make(chan struct{})
	svrDone := make(chan struct{})

	// Client goroutine
	go func() {
		defer close(cliDone)

		// 1) Write data to server
		if _, err := cli.Write(makePayload('A', kTestPayloadSize)); err != nil {
			t.Errorf("client write failed: %v", err)
			return
		}

		// 2) Read data from server
		if err := readFull(cli, 'B', kTestPayloadSize); err != nil {
			t.Errorf("client read failed: %v", err)
			return
		}

		// 3) Client closes write side
		if err := cli.CloseWrite(); err != nil {
			t.Errorf("client CloseWrite failed: %v", err)
			return
		}
		close(sigPeer)

		// 4) Client write must fail
		if _, err := cli.Write([]byte("X")); err == nil {
			t.Errorf("client write should fail after CloseWrite")
			return
		}

		// 5) Client can still read
		if err := readFull(cli, 'Y', kTestPayloadSize); err != nil {
			t.Errorf("client read after CloseWrite failed: %v", err)
			return
		}
	}()

	// Server goroutine
	go func() {
		defer close(svrDone)

		// 1) Read data from client
		if err := readFull(svr, 'A', kTestPayloadSize); err != nil {
			t.Errorf("server read failed: %v", err)
			return
		}

		// 1) Write data to client
		if _, err := svr.Write(makePayload('B', kTestPayloadSize)); err != nil {
			t.Errorf("server write failed: %v", err)
			return
		}

		<-sigPeer

		// 3) Read EOF after client CloseWrite
		n, err := svr.Read(make([]byte, 1))
		if n != 0 || err != io.EOF {
			t.Errorf("server should read EOF after client CloseWrite, got n=%d err=%v", n, err)
			return
		}

		// 4) Server can still write
		if _, err := svr.Write(makePayload('Y', kTestPayloadSize)); err != nil {
			t.Errorf("server write after client CloseWrite failed: %v", err)
			return
		}
	}()

	// Wait for both client and server goroutines to finish
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	select {
	case <-cliDone:
	case <-ctx.Done():
		t.Fatal("client timed out")
	}

	select {
	case <-svrDone:
	case <-ctx.Done():
		t.Fatal("server timed out")
	}
}

func TestServerCloseRead(t *testing.T) {
	cli, svr, err := getSmuxStreamPairV2()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cli.Close(); err != nil {
			t.Fatalf("Client Close failed: %v", err)
		}
	}()
	defer func() {
		if err := svr.Close(); err != nil {
			t.Fatalf("Server Close failed: %v", err)
		}
	}()

	sigPeer := make(chan struct{})
	cliDone := make(chan struct{})
	svrDone := make(chan struct{})

	// Client goroutine
	go func() {
		defer close(cliDone)

		// 1) Write data to server
		if _, err := cli.Write(makePayload('A', kTestPayloadSize)); err != nil {
			t.Errorf("client write failed: %v", err)
			return
		}

		<-sigPeer

		// 2) Client write must eventually fail after server closes read
		var writeErr error
		for i := 0; i < 10; i++ {
			if _, err := cli.Write([]byte("X")); err != nil {
				writeErr = err
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if writeErr == nil {
			t.Errorf("client write should eventually fail after server CloseRead")
			return
		}

		// 3) Client can still read
		if err := readFull(cli, 'Y', kTestPayloadSize); err != nil {
			t.Errorf("client read after server CloseRead failed: %v", err)
			return
		}
	}()

	// Server goroutine
	go func() {
		defer close(svrDone)

		// 1) Read data from client
		if err := readFull(svr, 'A', kTestPayloadSize); err != nil {
			t.Errorf("server read failed: %v", err)
			return
		}

		// 2) Server closes read side
		if err := svr.CloseRead(); err != nil {
			t.Errorf("server CloseRead failed: %v", err)
			return
		}
		close(sigPeer)

		// 3) Server read must return EOF
		n, err := svr.Read(make([]byte, 1))
		if n != 0 || err != io.EOF {
			t.Errorf("server read after CloseRead should return EOF, got n=%d err=%v", n, err)
			return
		}

		// 4) Server can still write
		if _, err := svr.Write(makePayload('Y', kTestPayloadSize)); err != nil {
			t.Errorf("server write after CloseRead failed: %v", err)
			return
		}
	}()

	// Wait for both client and server goroutines to finish
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	select {
	case <-cliDone:
	case <-ctx.Done():
		t.Fatal("client timed out")
	}

	select {
	case <-svrDone:
	case <-ctx.Done():
		t.Fatal("server timed out")
	}
}

func TestServerCloseWrite(t *testing.T) {
	cli, svr, err := getSmuxStreamPairV2()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cli.Close(); err != nil {
			t.Fatalf("Client Close failed: %v", err)
		}
	}()
	defer func() {
		if err := svr.Close(); err != nil {
			t.Fatalf("Server Close failed: %v", err)
		}
	}()

	sigPeer := make(chan struct{})
	cliDone := make(chan struct{})
	svrDone := make(chan struct{})

	// Client goroutine
	go func() {
		defer close(cliDone)

		// 1) Read data from server
		if err := readFull(cli, 'B', kTestPayloadSize-50000); err != nil {
			t.Errorf("client read failed: %v", err)
			return
		}

		<-sigPeer

		// 2) Read remaining data that was sent before server CloseWrite
		if err := readFull(cli, 'B', 50000); err != nil {
			t.Errorf("client failed to read remaining data after server CloseWrite: %v", err)
			return
		}

		// 3) Client should read EOF
		n, err := cli.Read(make([]byte, 1))
		if n != 0 || err != io.EOF {
			t.Errorf("client should read EOF after server CloseWrite, got n=%d err=%v", n, err)
			return
		}

		// 4) Client can still write
		if _, err := cli.Write(makePayload('X', kTestPayloadSize)); err != nil {
			t.Errorf("client write after server CloseWrite failed: %v", err)
			return
		}
	}()

	// Server goroutine
	go func() {
		defer close(svrDone)

		// 1) Write data to client
		if _, err := svr.Write(makePayload('B', kTestPayloadSize)); err != nil {
			t.Errorf("server write failed: %v", err)
			return
		}

		// 2) Server closes write side
		if err := svr.CloseWrite(); err != nil {
			t.Errorf("server CloseWrite failed: %v", err)
			return
		}

		close(sigPeer)

		// 3) Server write must fail
		if _, err := svr.Write([]byte("X")); err == nil {
			t.Errorf("server write should fail after CloseWrite")
			return
		}

		// 4) Server can still read
		if err := readFull(svr, 'X', kTestPayloadSize); err != nil {
			t.Errorf("server read after CloseWrite failed: %v", err)
			return
		}
	}()

	// Wait for both client and server goroutines to finish
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	select {
	case <-cliDone:
	case <-ctx.Done():
		t.Fatal("client timed out")
	}

	select {
	case <-svrDone:
	case <-ctx.Done():
		t.Fatal("server timed out")
	}
}
