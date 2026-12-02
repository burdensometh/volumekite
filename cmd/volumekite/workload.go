package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"

	"volumekite/attach"
	"volumekite/claims"
	"volumekite/ledger"
)

type sessionFile struct {
	Volume    string `json:"volume"`
	Node      string `json:"node"`
	Epoch     uint64 `json:"epoch"`
	Token     string `json:"token"`
	AttachKey string `json:"attachKey"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

func (f sessionFile) credential() attach.Credential {
	return attach.Credential{Node: f.Node, Epoch: f.Epoch, Token: f.Token, ReadOnly: f.ReadOnly}
}

func loadSession(path string) (sessionFile, error) {
	var session sessionFile
	if err := readInput(path, &session); err != nil {
		return sessionFile{}, err
	}
	if !ledger.ValidDeviceID(session.Volume) || !ledger.ValidName(session.Node) || session.Epoch == 0 ||
		len(session.Token) != 48 {
		return sessionFile{}, errors.New("invalid attachment session file")
	}
	if _, err := hex.DecodeString(session.Token); err != nil {
		return sessionFile{}, errors.New("invalid attachment token")
	}
	return session, nil
}

func connect(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("connect", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	var server serverFlags
	server.attach(f)
	volume := f.String("volume", "", "bound volume ID")
	node := f.String("node", "", "target node name")
	previousFile := f.String("previous", "", "previous session used for a handoff")
	readOnly := f.Bool("read-only", false, "request an independent read-only attachment on a shared-read volume")
	sessionPath := f.String("session", "", "new session output path")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || *sessionPath == "" || !ledger.ValidDeviceID(*volume) || !ledger.ValidName(*node) {
		return errors.New("connect requires a valid -volume, -node, and -session path")
	}
	input := attach.ConnectSpec{Node: *node, ReadOnly: *readOnly}
	if *previousFile != "" {
		session, err := loadSession(*previousFile)
		if err != nil {
			return err
		}
		if session.Volume != *volume {
			return errors.New("previous session belongs to a different volume")
		}
		old := session.credential()
		input.Previous = &old
	}
	// Prepare the private output before asking the controller to move the volume.
	temp, err := stagedOutput(*sessionPath)
	if err != nil {
		return err
	}
	defer temp.Close()
	defer os.Remove(temp.Name())
	client, err := server.client()
	if err != nil {
		return err
	}
	defer client.close()
	var result ledger.Attachment
	if err := client.json(http.MethodPost, "/v1/volumes/"+*volume+"/attach", input, &result); err != nil {
		return err
	}
	if result.Volume != *volume || result.Node != *node || result.Epoch == 0 || len(result.Token) != 48 {
		return errors.New("controller returned an invalid attachment")
	}
	if err := printJSON(temp, result); err != nil {
		return err
	}
	if err := publishOutput(temp, *sessionPath); err != nil {
		return err
	}
	return printJSON(out, claims.AttachmentStatus{
		Volume: result.Volume, Node: result.Node, Epoch: result.Epoch, AttachKey: result.AttachKey,
	})
}

func stagedOutput(path string) (*os.File, error) {
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
		return nil, errors.New("output path must be a regular file or absent")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return os.CreateTemp(filepath.Dir(path), ".volumekite-*")
}

func publishOutput(temp *os.File, path string) error {
	if err := temp.Sync(); err != nil {
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(temp.Name(), path)
}

type transferOptions struct {
	serverFlags
	sessionPath string
	file        string
	offset      int64
	length      int64
}

type transferReceipt struct {
	Volume string `json:"volume"`
	Offset int64  `json:"offset"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

func transfer(mode string, args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet(mode, flag.ContinueOnError)
	f.SetOutput(diagnostics)
	var opts transferOptions
	opts.serverFlags.attach(f)
	f.StringVar(&opts.sessionPath, "session", "", "attachment session JSON")
	f.StringVar(&opts.file, "file", "", "regular workload input or output file")
	f.Int64Var(&opts.offset, "offset", 0, "starting byte offset")
	if mode == "read" {
		f.Int64Var(&opts.length, "length", -1, "number of bytes to read")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || opts.sessionPath == "" || opts.file == "" ||
		opts.offset < 0 || (mode == "read" && opts.length < 0) {
		return errors.New("transfer requires -session, -file, a nonnegative -offset, and -length for read")
	}
	session, err := loadSession(opts.sessionPath)
	if err != nil {
		return err
	}
	client, err := opts.client()
	if err != nil {
		return err
	}
	defer client.close()
	if mode == "read" {
		result, err := opts.pull(client, session)
		if err != nil {
			return err
		}
		return printJSON(out, result)
	}
	result, err := opts.push(client, session)
	if err != nil {
		return err
	}
	return printJSON(out, result)
}

func (o transferOptions) pull(client *controlClient, session sessionFile) (transferReceipt, error) {
	var result transferReceipt
	if err := client.checkRange(session, o.offset, o.length); err != nil {
		return result, err
	}
	if same, err := sameFile(o.file, o.sessionPath); err != nil || same {
		if err != nil {
			return result, err
		}
		return result, errors.New("output file cannot replace the attachment session")
	}
	temp, err := stagedOutput(o.file)
	if err != nil {
		return result, err
	}
	defer temp.Close()
	defer os.Remove(temp.Name())
	hash := sha256.New()
	dest := io.MultiWriter(temp, hash)
	for done := int64(0); ; {
		length := min(attach.MaxTransfer, o.length-done)
		data, err := client.readData(session, o.offset+done, length)
		if err != nil {
			return result, fmt.Errorf("read after %d bytes: %w", done, err)
		}
		if _, err := dest.Write(data); err != nil {
			return result, err
		}
		done += length
		if done == o.length {
			break
		}
	}
	if err := publishOutput(temp, o.file); err != nil {
		return result, err
	}
	return transferReceipt{Volume: session.Volume, Offset: o.offset, Bytes: o.length, SHA256: hex.EncodeToString(hash.Sum(nil))}, nil
}

func sameFile(first, second string) (bool, error) {
	left, err := os.Stat(first)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	right, err := os.Stat(second)
	if err != nil {
		return false, err
	}
	return os.SameFile(left, right), nil
}

func (o transferOptions) push(client *controlClient, session sessionFile) (transferReceipt, error) {
	var result transferReceipt
	if session.ReadOnly {
		return result, errors.New("read-only session cannot write")
	}
	file, err := os.Open(o.file)
	if err != nil {
		return result, err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return result, err
	}
	if !stat.Mode().IsRegular() {
		return result, errors.New("write requires a regular input file")
	}
	length := stat.Size()
	if err := client.checkRange(session, o.offset, length); err != nil {
		return result, err
	}
	hash := sha256.New()
	buf := make([]byte, min(attach.MaxTransfer, length))
	for done := int64(0); ; {
		n := min(int64(len(buf)), length-done)
		part := buf[:n]
		if _, err := io.ReadFull(file, part); err != nil {
			return result, fmt.Errorf("input read after %d bytes: %w", done, err)
		}
		if err := client.writeData(session, o.offset+done, part); err != nil {
			return result, fmt.Errorf("write after %d confirmed bytes: %w", done, err)
		}
		hash.Write(part)
		done += n
		if done == length {
			break
		}
	}
	return transferReceipt{Volume: session.Volume, Offset: o.offset, Bytes: length, SHA256: hex.EncodeToString(hash.Sum(nil))}, nil
}

func (c *controlClient) checkRange(session sessionFile, offset, length int64) error {
	var status claims.VolumeStatus
	if err := c.json(http.MethodGet, "/v1/volumes/"+session.Volume, nil, &status); err != nil {
		return err
	}
	active := status.Active != nil && status.Active.Node == session.Node && status.Active.Epoch == session.Epoch
	if session.ReadOnly {
		active = false
		for _, reader := range status.Readers {
			if reader.Node == session.Node && reader.Epoch == session.Epoch && reader.ReadOnly {
				active = true
				break
			}
		}
	}
	if status.Volume.ID != session.Volume || !active {
		return errors.New("session is not the currently active attachment")
	}
	if offset > status.Volume.Bytes || length > status.Volume.Bytes-offset {
		return errors.New("requested range exceeds volume capacity")
	}
	return nil
}

func (c *controlClient) readData(session sessionFile, offset, length int64) ([]byte, error) {
	query := url.Values{
		"offset": []string{strconv.FormatInt(offset, 10)},
		"length": []string{strconv.FormatInt(length, 10)},
	}
	a := session.credential()
	resp, err := c.request(http.MethodGet, "/v1/volumes/"+session.Volume+"/data", query, nil, "", &a)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, length+1))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) != length {
		return nil, errors.New("controller returned an unexpected length")
	}
	return payload, nil
}

func (c *controlClient) writeData(session sessionFile, offset int64, data []byte) error {
	query := url.Values{"offset": []string{strconv.FormatInt(offset, 10)}}
	a := session.credential()
	resp, err := c.request(http.MethodPut, "/v1/volumes/"+session.Volume+"/data", query, bytes.NewReader(data), "application/octet-stream", &a)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("unexpected data write status %d", resp.StatusCode)
	}
	return nil
}
