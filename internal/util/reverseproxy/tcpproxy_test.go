package reverseproxy

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"
)

func helloServer(host string, port int, stop chan struct{}) error {
	l, err := net.Listen("tcp", net.JoinHostPort(host, fmt.Sprintf("%d", port)))
	if err != nil {
		return err
	}
	defer l.Close()

	done := false
	go func() {
		<-stop
		done = true
		l.Close()
	}()

	for {
		if done {
			return nil
		}
		conn, err := l.Accept()
		if err != nil {
			if done {
				return nil
			}
			return err
		}
		conn.Write([]byte("Hello!\n"))
		conn.Close()
	}
}

func callServer(host string, port int) (string, error) {
	conn, err := net.Dial("tcp", net.JoinHostPort(host, fmt.Sprintf("%d", port)))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	buf := bufio.NewReader(conn)
	return buf.ReadString('\n')
}

func TestProxyNormal(t *testing.T) {
	stopP := make(chan struct{}, 1)
	req := Request{
		LocalPort:  30390,
		RemoteIP:   "127.0.0.1",
		RemotePort: 30391,
		StopCh:     stopP,
		MaxRetry:   2,
	}

	if err := Proxy(req); err != nil {
		t.Errorf("unexpected error starting proxy: %s", err)
	}

	stopS := make(chan struct{}, 1)
	go func() {
		if err := helloServer("127.0.0.1", 30391, stopS); err != nil {
			t.Errorf("unexpected error running helloServer: %s", err)
		}
	}()

	<-time.After(time.Second)

	res, err := callServer("127.0.0.1", 30390)
	if err != nil {
		t.Errorf("unexpected error calling helloServer via proxy: %s", err)
	}

	if res != "Hello!\n" {
		t.Errorf("unexpected answer calling helloServer via proxy: %s", res)
	}

	stopP <- struct{}{}
	stopS <- struct{}{}
}

func TestProxyRefused(t *testing.T) {
	stopP := make(chan struct{}, 1)
	req := Request{
		LocalPort:  30490,
		RemoteIP:   "127.0.0.1",
		RemotePort: 30392,
		StopCh:     stopP,
		MaxRetry:   1,
	}

	if err := Proxy(req); err != nil {
		t.Errorf("unexpected error starting proxy: %s", err)
	}

	_, err := callServer("127.0.0.1", 30490)
	if err == nil {
		t.Errorf("expected error calling helloServer via proxy but didn't get any")
	}

	stopP <- struct{}{}
}

func TestProxyNotReady(t *testing.T) {
	stopP := make(chan struct{}, 1)
	req := Request{
		LocalPort:  30590,
		RemoteIP:   "127.0.0.1",
		RemotePort: 30393,
		StopCh:     stopP,
		MaxRetry:   2,
	}

	if err := Proxy(req); err != nil {
		t.Errorf("unexpected error starting proxy: %s", err)
	}

	<-time.After(time.Second)

	res, err := callServer("127.0.0.1", 30590)
	if err != io.EOF {
		t.Errorf("unexpected error calling helloServer via proxy: %s", err)
	}

	if res != "" {
		t.Errorf("unexpected answer calling helloServer via proxy: %s", res)
	}

	stopS := make(chan struct{}, 1)
	go func() {
		if err := helloServer("127.0.0.1", 30393, stopS); err != nil {
			t.Errorf("unexpected error running helloServer: %s", err)
		}
	}()

	<-time.After(time.Second)

	res, err = callServer("127.0.0.1", 30590)
	if err != nil {
		t.Errorf("unexpected error calling helloServer via proxy: %s", err)
	}

	if res != "Hello!\n" {
		t.Errorf("unexpected answer calling helloServer via proxy: %s", res)
	}

	stopP <- struct{}{}
	stopS <- struct{}{}
}

func TestProxyIPv6Normal(t *testing.T) {
	stopP := make(chan struct{}, 1)
	req := Request{
		LocalPort:  30690,
		RemoteIP:   "::1",
		RemotePort: 30691,
		StopCh:     stopP,
		MaxRetry:   2,
	}

	if err := Proxy(req); err != nil {
		t.Errorf("unexpected error starting proxy: %s", err)
	}

	stopS := make(chan struct{}, 1)
	go func() {
		if err := helloServer("::1", 30691, stopS); err != nil {
			t.Errorf("unexpected error running helloServer: %s", err)
		}
	}()

	<-time.After(time.Second)

	res, err := callServer("::1", 30690)
	if err != nil {
		t.Errorf("unexpected error calling helloServer via proxy: %s", err)
	}

	if res != "Hello!\n" {
		t.Errorf("unexpected answer calling helloServer via proxy: %s", res)
	}

	stopP <- struct{}{}
	stopS <- struct{}{}
}

func TestProxyWithListener(t *testing.T) {
	l, err := net.Listen("tcp", "0.0.0.0:30790")
	if err != nil {
		t.Fatalf("unexpected error binding listener: %s", err)
	}

	stopP := make(chan struct{}, 1)
	req := Request{
		LocalPort:  30790,
		RemoteIP:   "127.0.0.1",
		RemotePort: 30791,
		StopCh:     stopP,
		MaxRetry:   2,
		Listener:   l,
	}

	if err := Proxy(req); err != nil {
		t.Errorf("unexpected error starting proxy with listener: %s", err)
	}

	stopS := make(chan struct{}, 1)
	go func() {
		if err := helloServer("127.0.0.1", 30791, stopS); err != nil {
			t.Errorf("unexpected error running helloServer: %s", err)
		}
	}()

	<-time.After(time.Second)

	res, err := callServer("127.0.0.1", 30790)
	if err != nil {
		t.Errorf("unexpected error calling helloServer via proxy: %s", err)
	}

	if res != "Hello!\n" {
		t.Errorf("unexpected answer calling helloServer via proxy: %s", res)
	}

	stopP <- struct{}{}
	stopS <- struct{}{}
}

func echoServer(host string, port int, stop chan struct{}) error {
	l, err := net.Listen("tcp", net.JoinHostPort(host, fmt.Sprintf("%d", port)))
	if err != nil {
		return err
	}
	go func() {
		<-stop
		l.Close()
	}()
	for {
		conn, err := l.Accept()
		if err != nil {
			return nil
		}
		go func() {
			defer conn.Close()
			line, err := bufio.NewReader(conn).ReadString('\n')
			if err != nil {
				return
			}
			conn.Write([]byte("echo:" + line))
		}()
	}
}

func startProxy(t *testing.T, local, remote, maxRetry int, wait time.Duration) (chan struct{}, time.Duration) {
	stop := make(chan struct{}, 1)
	start := time.Now()
	err := Proxy(Request{
		LocalPort:   local,
		RemoteIP:    "127.0.0.1",
		RemotePort:  remote,
		StopCh:      stop,
		MaxRetry:    maxRetry,
		InitialWait: wait,
	})
	if err != nil {
		t.Fatalf("unexpected error starting proxy: %s", err)
	}
	return stop, time.Since(start)
}

func dialAndSend(port int, msg string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", fmt.Sprintf("%d", port)), time.Second)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write([]byte(msg + "\n")); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func TestProxyListensImmediately(t *testing.T) {
	stopP, took := startProxy(t, 30890, 30891, 2, 0)
	defer func() { stopP <- struct{}{} }()

	if took > 500*time.Millisecond {
		t.Errorf("expected proxy to return immediately, took %s", took)
	}
	conn, err := net.DialTimeout("tcp", "127.0.0.1:30890", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("expected proxy to listen immediately: %s", err)
	}
	conn.Close()
}

func TestProxyHoldsEarlyConnection(t *testing.T) {
	stopP, _ := startProxy(t, 30892, 30893, 5, 0)
	defer func() { stopP <- struct{}{} }()

	conn, err := dialAndSend(30892, "early")
	if err != nil {
		t.Fatalf("unexpected error connecting to proxy: %s", err)
	}
	defer conn.Close()

	<-time.After(time.Second)
	stopS := make(chan struct{}, 1)
	defer func() { stopS <- struct{}{} }()
	go echoServer("127.0.0.1", 30893, stopS)

	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	res, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatalf("unexpected error reading relayed answer: %s", err)
	}
	if res != "echo:early\n" {
		t.Errorf("unexpected answer: %q", res)
	}
}

func TestProxyEarlyConnectionTimeout(t *testing.T) {
	before := runtime.NumGoroutine()
	stopP, _ := startProxy(t, 30894, 30895, 1, 0)

	conn, err := dialAndSend(30894, "never")
	if err != nil {
		t.Fatalf("unexpected error connecting to proxy: %s", err)
	}
	start := time.Now()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err = bufio.NewReader(conn).ReadString('\n')
	took := time.Since(start)
	conn.Close()
	if ne, ok := err.(net.Error); err == nil || (ok && ne.Timeout()) {
		t.Errorf("expected connection to be closed by the proxy, got: %v", err)
	}
	if took < 800*time.Millisecond || took > 3*time.Second {
		t.Errorf("expected connection to be closed after ~1s, took %s", took)
	}

	stopP <- struct{}{}
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before {
		t.Errorf("goroutine leak: %d before, %d after", before, n)
	}
}

func TestProxyConcurrentEarlyConnections(t *testing.T) {
	stopP, _ := startProxy(t, 30896, 30897, 5, 0)
	defer func() { stopP <- struct{}{} }()

	conns := []net.Conn{}
	for i := 0; i < 10; i++ {
		conn, err := dialAndSend(30896, fmt.Sprintf("client-%d", i))
		if err != nil {
			t.Fatalf("unexpected error connecting to proxy: %s", err)
		}
		defer conn.Close()
		conns = append(conns, conn)
	}

	<-time.After(time.Second)
	stopS := make(chan struct{}, 1)
	defer func() { stopS <- struct{}{} }()
	go echoServer("127.0.0.1", 30897, stopS)

	var wg sync.WaitGroup
	for i, conn := range conns {
		wg.Add(1)
		go func(i int, conn net.Conn) {
			defer wg.Done()
			conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			res, err := bufio.NewReader(conn).ReadString('\n')
			if err != nil {
				t.Errorf("client %d: unexpected error: %s", i, err)
				return
			}
			if want := fmt.Sprintf("echo:client-%d\n", i); res != want {
				t.Errorf("client %d: expected %q, got %q", i, want, res)
			}
		}(i, conn)
	}
	wg.Wait()
}

func TestProxyInitialWait(t *testing.T) {
	stopS := make(chan struct{}, 1)
	defer func() { stopS <- struct{}{} }()
	go func() {
		<-time.After(time.Second)
		echoServer("127.0.0.1", 30899, stopS)
	}()

	stopP, took := startProxy(t, 30898, 30899, 2, 5*time.Second)
	defer func() { stopP <- struct{}{} }()
	if took < 800*time.Millisecond || took > 3*time.Second {
		t.Errorf("expected proxy to return once the remote accepts (~1s), took %s", took)
	}

	conn, err := dialAndSend(30898, "ready")
	if err != nil {
		t.Fatalf("unexpected error connecting to proxy: %s", err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(time.Second))
	res, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || res != "echo:ready\n" {
		t.Errorf("unexpected answer %q: %v", res, err)
	}

	stopP2, took := startProxy(t, 30900, 30901, 1, time.Second)
	defer func() { stopP2 <- struct{}{} }()
	if took < 800*time.Millisecond || took > 3*time.Second {
		t.Errorf("expected proxy to give up waiting after ~1s, took %s", took)
	}
}

func TestProxyStartLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping timing comparison in short mode")
	}
	port := 30910
	t.Logf("| remote accepts after | InitialWait | Proxy() returned after | first answer after |")
	t.Logf("|---|---|---|---|")
	for _, remoteDelay := range []time.Duration{0, 2 * time.Second, -1} {
		for _, wait := range []time.Duration{5 * time.Second, 0} {
			local, remote := port, port+1
			port += 2
			stopS := make(chan struct{}, 1)
			if remoteDelay >= 0 {
				go func(delay time.Duration, remote int) {
					<-time.After(delay)
					echoServer("127.0.0.1", remote, stopS)
				}(remoteDelay, remote)
				if remoteDelay == 0 {
					<-time.After(100 * time.Millisecond)
				}
			}
			start := time.Now()
			stopP, took := startProxy(t, local, remote, 6, wait)
			answer := "-"
			if remoteDelay >= 0 {
				conn, err := dialAndSend(local, "ping")
				if err != nil {
					t.Fatalf("unexpected error connecting to proxy: %s", err)
				}
				conn.SetReadDeadline(time.Now().Add(10 * time.Second))
				if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
					t.Errorf("unexpected error reading answer: %s", err)
				}
				answer = time.Since(start).Round(10 * time.Millisecond).String()
				conn.Close()
			}
			delay := "never"
			if remoteDelay >= 0 {
				delay = remoteDelay.String()
			}
			t.Logf("| %s | %s | %s | %s |", delay, wait, took.Round(10*time.Millisecond), answer)
			stopP <- struct{}{}
			stopS <- struct{}{}
		}
	}
}
