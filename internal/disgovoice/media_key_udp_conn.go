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

	mu        sync.Mutex
	installed bool
}

func newMediaKeyTrackingUDPConn(daveSession godave.Session, ssrcLookup disgovoice.SsrcLookupFunc, opts ...disgovoice.UDPConnConfigOpt) disgovoice.UDPConn {
	return trackMediaKey(disgovoice.NewUDPConn(daveSession, ssrcLookup, opts...))
}

func trackMediaKey(conn disgovoice.UDPConn) *mediaKeyTrackingUDPConn {
	return &mediaKeyTrackingUDPConn{UDPConn: conn}
}

func (c *mediaKeyTrackingUDPConn) SetSecretKey(mode disgovoice.EncryptionMode, secretKey []byte) error {
	err := c.UDPConn.SetSecretKey(mode, secretKey)
	c.setInstalled(err == nil)
	return err
}

func (c *mediaKeyTrackingUDPConn) Close() error {
	c.setInstalled(false)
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

func (c *mediaKeyTrackingUDPConn) setInstalled(installed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.installed = installed
}
