package disgovoice

import (
	"errors"
	"sync"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
)

var errMediaKeyNotInstalled = errors.New("voice media key is not installed for the current voice session")

type mediaKeyTrackingUDPConn struct {
	disgovoice.UDPConn

	mu         sync.Mutex
	installed  bool
	generation uint64
}

type mediaKeyGeneration struct {
	tracker   *mediaKeyTrackingUDPConn
	sequence  uint64
	installed bool
}

func newMediaKeyTrackingUDPConn(daveSession godave.Session, ssrcLookup disgovoice.SsrcLookupFunc, opts ...disgovoice.UDPConnConfigOpt) disgovoice.UDPConn {
	return trackMediaKey(disgovoice.NewUDPConn(daveSession, ssrcLookup, opts...))
}

func trackMediaKey(conn disgovoice.UDPConn) *mediaKeyTrackingUDPConn {
	return &mediaKeyTrackingUDPConn{UDPConn: conn}
}

func currentMediaKeyGeneration(udp disgovoice.UDPConn) mediaKeyGeneration {
	tracker, tracked := udp.(*mediaKeyTrackingUDPConn)
	if !tracked || tracker == nil {
		return mediaKeyGeneration{installed: true}
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	return mediaKeyGeneration{tracker: tracker, sequence: tracker.generation, installed: tracker.installed}
}

func (g mediaKeyGeneration) write(udp disgovoice.UDPConn, p []byte) (int, error) {
	if g.tracker == nil {
		return udp.Write(p)
	}
	g.tracker.mu.Lock()
	defer g.tracker.mu.Unlock()
	if !g.tracker.installed || g.tracker.generation != g.sequence {
		return 0, errMediaKeyNotInstalled
	}
	return g.tracker.UDPConn.Write(p)
}

func (c *mediaKeyTrackingUDPConn) SetSecretKey(mode disgovoice.EncryptionMode, secretKey []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.UDPConn.SetSecretKey(mode, secretKey)
	c.installed = err == nil
	c.generation++
	return err
}

func (c *mediaKeyTrackingUDPConn) Close() error {
	c.mu.Lock()
	c.installed = false
	c.generation++
	c.mu.Unlock()
	return c.UDPConn.Close()
}

func (c *mediaKeyTrackingUDPConn) Write(p []byte) (int, error) {
	if !c.mediaKeyInstalled() {
		return 0, errMediaKeyNotInstalled
	}
	return c.UDPConn.Write(p)
}

func (c *mediaKeyTrackingUDPConn) mediaKeyInstalled() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.installed
}
