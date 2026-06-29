package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAuthorizePublish(t *testing.T) {
	n := &node{publishSecret: "s3cret"}
	req := httptest.NewRequest(http.MethodPost, "/publish", nil)
	if n.authorizePublish(req) {
		t.Fatal("expected unauthorized without header")
	}
	req.Header.Set("X-NextRelay-Secret", "s3cret")
	if !n.authorizePublish(req) {
		t.Fatal("expected authorized with matching secret")
	}
}

func TestAuthorizePublishDevMode(t *testing.T) {
	n := &node{publishSecret: ""}
	req := httptest.NewRequest(http.MethodPost, "/publish", nil)
	if !n.authorizePublish(req) {
		t.Fatal("dev mode should allow publish without secret")
	}
}
