package demo

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

const secGroup = "Security"

var securityDemos = []Demo{
	{Group: secGroup, Name: "permissions", Summary: "Users with publish/subscribe permissions.", Run: permissions},
	{Group: secGroup, Name: "accounts", Summary: "Accounts: isolated tenants sharing only what they export.", Run: accounts},
	{Group: secGroup, Name: "nkey", Summary: "NKey authentication: Ed25519 challenge, no shared secret.", OwnServer: true, Run: nkeyAuth},
	{Group: secGroup, Name: "jwt", Summary: "Decentralised auth: operator → account → user JWTs.", OwnServer: true, Run: jwtAuth},
	{Group: secGroup, Name: "callout", Summary: "Auth callout: your own service decides who may connect.", OwnServer: true, Run: authCallout},
	{Group: secGroup, Name: "tls", Summary: "TLS with mutual certificate verification.", OwnServer: true, Run: mutualTLS},
}

// refused expects a connection attempt to fail.
func (e *Env) refused(who, url string, opts ...nats.Option) {
	nc, err := nats.Connect(url, opts...)
	if err == nil {
		nc.Close()
	}
	e.Expect(err != nil, "%s is refused: %v", who, err)
}

func permissions(e *Env) {
	admin := e.Connect()
	errs := make(chan error, 10)
	viewer := e.Connect(nats.UserInfo("viewer", "viewer"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { errs <- err }))
	denied := func() error {
		select {
		case err := <-errs:
			return err
		case <-time.After(2 * time.Second):
			return nil
		}
	}

	e.Step("viewer may subscribe to demo.perm.>")
	sub := must(viewer.SubscribeSync("demo.perm.news"))
	check(viewer.Flush())
	check(admin.Publish("demo.perm.news", []byte("hi")))
	e.Expect(string(next(sub).Data) == "hi", "viewer received demo.perm.news")

	e.Step("...but not to demo.perm.secret, and may not publish news")
	must(viewer.SubscribeSync("demo.perm.secret"))
	err := denied()
	e.Expect(errors.Is(err, nats.ErrPermissionViolation), "%v", err)
	check(viewer.Publish("demo.perm.news", []byte("fake")))
	err = denied()
	e.Expect(errors.Is(err, nats.ErrPermissionViolation), "%v", err)

	e.refused("a wrong password", e.NATS, nats.UserInfo("viewer", "nope"))
}

func accounts(e *Env) {
	play := e.Connect()
	partner := e.Connect(nats.UserInfo("partner", "partner"))

	e.Step("Same subject, different accounts")
	sub := must(partner.SubscribeSync("demo.private"))
	check(partner.Flush())
	check(play.Publish("demo.private", nil))
	check(play.Flush())
	e.Expect(silent(sub), "PARTNER does not see PLAY's messages")

	e.Step("Stream import: PLAY exports demo.shared.ticks, PARTNER sees from_play.demo.shared.ticks")
	ticks := must(partner.SubscribeSync("from_play.>"))
	check(partner.Flush())
	check(play.Publish("demo.shared.ticks", []byte("tick")))
	e.Expect(string(next(ticks).Data) == "tick", "the exported subject crosses the boundary")

	e.Step("Service import: PARTNER calls time.now, answered inside PLAY")
	must(play.Subscribe("demo.shared.time", func(m *nats.Msg) { _ = m.Respond([]byte(time.Now().Format(time.RFC3339))) }))
	check(play.Flush())
	r := must(partner.Request("time.now", nil, 2*time.Second))
	e.Expect(len(r.Data) > 0, "reply: %s", r.Data)
}

func nkeyAuth(e *Env) {
	e.Step("Generate a user key pair; the server config only holds the public key")
	kp := must(nkeys.CreateUser())
	pub := must(kp.PublicKey())
	e.Say("public key %s", pub)
	s := e.Server(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		authorization { users: [ { nkey: %s } ] }`, pub))

	e.Step("Connect by signing the server's nonce")
	nc := e.ConnectTo(s.ClientURL(), nats.Nkey(pub, kp.Sign))
	e.Expect(nc.IsConnected(), "authenticated")

	other := must(nkeys.CreateUser())
	e.refused("an unknown key", s.ClientURL(), nats.Nkey(must(other.PublicKey()), other.Sign))
}

func jwtAuth(e *Env) {
	e.Step("Create an operator and let it sign two accounts")
	op, sysKP, accKP := must(nkeys.CreateOperator()), must(nkeys.CreateAccount()), must(nkeys.CreateAccount())
	opPub, sysPub, accPub := must(op.PublicKey()), must(sysKP.PublicKey()), must(accKP.PublicKey())

	oc := jwt.NewOperatorClaims(opPub)
	oc.Name, oc.SystemAccount = "playground-operator", sysPub
	sc := jwt.NewAccountClaims(sysPub)
	sc.Name = "SYS"
	ac := jwt.NewAccountClaims(accPub)
	ac.Name = "TEAM"
	ac.Limits.Conn = 2

	e.Step("The server only trusts the operator; it holds no user list at all")
	s := e.Server(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		operator: %s
		system_account: %s
		resolver: MEMORY
		resolver_preload: { %s: %s, %s: %s }`,
		must(oc.Encode(op)), sysPub,
		sysPub, must(sc.Encode(op)), accPub, must(ac.Encode(op))))

	issue := func(name string, signer nkeys.KeyPair) nats.Option {
		u := must(nkeys.CreateUser())
		uc := jwt.NewUserClaims(must(u.PublicKey()))
		uc.Name = name
		uc.Expires = time.Now().Add(time.Hour).Unix()
		uc.Pub.Allow.Add("team.>")
		return nats.UserJWTAndSeed(must(uc.Encode(signer)), string(must(u.Seed())))
	}

	e.Step("The account issues users on its own, without touching the server")
	alice := issue("alice", accKP)
	nc := e.ConnectTo(s.ClientURL(), alice)
	check(nc.Publish("team.hello", nil))
	check(nc.Flush())
	e.Expect(nc.LastError() == nil, "alice is in and may publish to team.>")

	e.refused("a user signed by an unknown account", s.ClientURL(), issue("mallory", must(nkeys.CreateAccount())))

	e.Step("Limits come with the account JWT: at most 2 connections")
	e.ConnectTo(s.ClientURL(), issue("bob", accKP))
	e.refused("a third connection", s.ClientURL(), issue("carol", accKP))
}

func authCallout(e *Env) {
	issuer := must(nkeys.CreateAccount())
	s := e.Server(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		authorization {
			users: [ { user: auth, password: auth } ]
			auth_callout { issuer: %s, auth_users: [ auth ] }
		}`, must(issuer.PublicKey())))

	e.Step("Start an auth service on $SYS.REQ.USER.AUTH: any user with password 'open-sesame'")
	authorize := func(token string) (string, error) {
		req, err := jwt.DecodeAuthorizationRequestClaims(token)
		if err != nil {
			return "", err
		}
		resp := jwt.NewAuthorizationResponseClaims(req.UserNkey)
		resp.Audience = req.Server.ID
		user := req.ConnectOptions.Username
		if req.ConnectOptions.Password == "open-sesame" {
			uc := jwt.NewUserClaims(req.UserNkey)
			uc.Name, uc.Audience = user, "$G"
			uc.Pub.Allow.Add("home." + user + ".>")
			if resp.Jwt, err = uc.Encode(issuer); err != nil {
				return "", err
			}
		} else {
			resp.Error = "wrong password"
		}
		e.Say("auth service: %q → allowed=%v", user, resp.Jwt != "")
		return resp.Encode(issuer)
	}
	svc := e.ConnectTo(s.ClientURL(), nats.UserInfo("auth", "auth"))
	must(svc.Subscribe("$SYS.REQ.USER.AUTH", func(m *nats.Msg) {
		if out, err := authorize(string(m.Data)); err == nil {
			_ = m.Respond([]byte(out))
		}
	}))
	check(svc.Flush())

	e.Step("Connect as alice with the right and the wrong password")
	denied := make(chan error, 1)
	nc := e.ConnectTo(s.ClientURL(), nats.UserInfo("alice", "open-sesame"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { denied <- err }))
	e.Expect(nc.IsConnected(), "alice is in")
	e.refused("a wrong password", s.ClientURL(), nats.UserInfo("alice", "guess"))

	e.Step("The service also decided alice's permissions")
	check(nc.Publish("home.bob.door", nil))
	check(nc.Flush())
	select {
	case err := <-denied:
		e.Expect(strings.Contains(strings.ToLower(err.Error()), "permissions violation"), "%v", err)
	case <-time.After(2 * time.Second):
		check(errors.New("publish outside home.alice.> was not denied"))
	}
}

func mutualTLS(e *Env) {
	dir := e.TempDir()
	e.Step("Create a throwaway CA, a server certificate and a client certificate")
	ca := newCA()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		check(os.WriteFile(p, data, 0o600))
		return p
	}
	sc, sk := ca.issue("localhost")
	cc, ck := ca.issue("client")
	s := e.Server(fmt.Sprintf(`
		listen: 127.0.0.1:-1
		tls { cert_file: %q, key_file: %q, ca_file: %q, verify: true }`,
		write("server.pem", sc), write("server.key", sk), write("ca.pem", ca.pem)))

	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	trust := nats.Secure(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})

	e.Step("Connect with the client certificate")
	nc := e.ConnectTo(s.ClientURL(), trust, nats.ClientCert(write("client.pem", cc), write("client.key", ck)))
	st := must(nc.TLSConnectionState())
	e.Expect(st.HandshakeComplete, "%s, server is %s", tls.VersionName(st.Version), st.PeerCertificates[0].Subject.CommonName)

	e.refused("a client without a certificate", s.ClientURL(), trust)
	e.refused("a client that does not trust the CA", s.ClientURL(), nats.Secure())
}

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newCA() authority {
	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	t := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "natsplay CA"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der := must(x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key))
	return authority{must(x509.ParseCertificate(der)), key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func (ca authority) issue(name string) (certPEM, keyPEM []byte) {
	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	t := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:    []string{"localhost"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der := must(x509.CreateCertificate(rand.Reader, t, ca.cert, &key.PublicKey, ca.key))
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: must(x509.MarshalPKCS8PrivateKey(key))})
}
