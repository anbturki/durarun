package main

import (
	"net"
	"net/http"
	"time"

	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/config"
)

const probeTimeout = 2 * time.Second

// probe answers whether the engine's own listener is ready, on loopback whatever host it
// binds: the container's health check, as the image has no shell or client.
func probe() bool {
	_, port, err := net.SplitHostPort(config.FromEnv().Addr)
	if err != nil {
		return false
	}
	client := &http.Client{Timeout: probeTimeout, Transport: &http.Transport{Proxy: nil}}
	response, err := client.Get("http://" + net.JoinHostPort("127.0.0.1", port) + httpserver.ReadinessPath)
	if err != nil {
		return false
	}
	_ = response.Body.Close()
	return response.StatusCode == http.StatusOK
}
