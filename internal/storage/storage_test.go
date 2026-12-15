package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewStorage_ReturnsWorkingStorage(t *testing.T) {
	store := NewStorage(5*time.Minute, time.Second, DefaultOptions())
	require.NotNil(t, store)
	assert.NotNil(t, store.GetStopList())
	assert.Empty(t, store.GetTop(10))
}
