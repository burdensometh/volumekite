package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"volumekite/attach"
)

const maxResponse = 16 << 20
const defaultEndpoint = "http://127.0.0.1:8080"

type controlClient struct {
	base   url.URL
	client http.Client
}

type responseError struct {
	Status  int
	Code    string
	Message string
}

func (e responseError) Error() string {
	return fmt.Sprintf("HTTP %d %s: %s", e.Status, e.Code, e.Message)
}

func newClient(endpoint string, timeout time.Duration) (*controlClient, error) {
	base, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	host, port, err := net.SplitHostPort(base.Host)
	if err != nil || base.Scheme != "http" || base.User != nil ||
		(base.Path != "" && base.Path != "/") || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return nil, errors.New("endpoint must be an http URL with a literal loopback address and a port")
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return nil, errors.New("endpoint must use a literal loopback address")
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return nil, errors.New("endpoint must specify a valid TCP port")
	}
	if timeout <= 0 {
		return nil, errors.New("request timeout must be positive")
	}
	return &controlClient{
		base: *base,
		client: http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				DialContext:     (&net.Dialer{Timeout: timeout, KeepAlive: 15 * time.Second}).DialContext,
				MaxIdleConns:    2,
				IdleConnTimeout: 30 * time.Second,
			},
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (c *controlClient) close() {
	c.client.CloseIdleConnections()
}

func (c *controlClient) request(method, path string, query url.Values, body io.Reader, media string, credential *attach.Credential) (*http.Response, error) {
	target := c.base
	target.Path = path
	target.RawPath = ""
	target.RawQuery = query.Encode()
	req, err := http.NewRequest(method, target.String(), body)
	if err != nil {
		return nil, err
	}
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	if credential != nil {
		req.Header.Set("VolumeKite-Node", credential.Node)
		req.Header.Set("VolumeKite-Epoch", strconv.FormatUint(credential.Epoch, 10))
		req.Header.Set("Authorization", "VolumeKite "+credential.Token)
		if credential.ReadOnly {
			req.Header.Set("VolumeKite-Read-Only", "true")
		}
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		return nil, decodeResponseError(resp)
	}
	return resp, nil
}

func decodeResponseError(resp *http.Response) error {
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 8192))
	result := responseError{Status: resp.StatusCode, Code: "request_failed", Message: http.StatusText(resp.StatusCode)}
	if err != nil {
		return result
	}
	var details struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(payload, &details); err == nil && details.Code != "" {
		result.Code, result.Message = details.Code, details.Message
	} else if detail := strings.TrimSpace(string(payload)); detail != "" {
		result.Message = detail
	}
	return result
}

func (c *controlClient) json(method, path string, input, output any) error {
	var body io.Reader
	var media string
	if input != nil {
		payload, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(payload)
		media = "application/json"
	}
	resp, err := c.request(method, path, nil, body, media, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return err
	}
	if len(payload) > maxResponse {
		return errors.New("server returned an oversized JSON response")
	}
	if output == nil {
		return nil
	}
	return json.Unmarshal(payload, output)
}
