/*
 *  Unit test of src/schema_registry_config.* (specs/schema-registry-tls-auth.md, R1-R3, R6, R9, R10).
 *  No network, no files: settings and file existence are simulated.
 *  Usage: schema_registry_config_test
 */

#include "schema_registry_config.h"

#include <cstdio>
#include <map>
#include <set>
#include <string>

using namespace schema_registry;

namespace
{
	int g_checks = 0;
	int g_failures = 0;

	void check(bool ok, const std::string& what)
	{
		++g_checks;
		if (!ok) ++g_failures;
		std::printf("  %s %s\n", ok ? "ok  " : "FAIL", what.c_str());
	}

	bool has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

	std::set<std::string> g_files = {"/ca.pem", "/client.p12", "/client.crt", "/client.key"};

	struct Parsed
	{
		bool ok;
		RegistryConfig cfg;
		std::string error;
	};

	Parsed parse(const std::map<std::string, std::string>& s, bool windows = false)
	{
		Parsed p;
		p.ok = parseRegistryConfig(
			[&](std::string_view k) { auto it = s.find(std::string(k)); return it == s.end() ? std::string() : it->second; },
			p.cfg, p.error, windows, [](const std::string& f) { return g_files.count(f) > 0; });
		return p;
	}

	void defaults()
	{
		std::printf("R4 defaults\n");
		Parsed p = parse({});
		check(p.ok, "no settings is valid");
		check(!p.cfg.hasBasic && p.cfg.bearerToken.empty() && p.cfg.caLocation.empty(), "no auth, system trust");
		check(p.cfg.verifyHost && p.cfg.verifyPeer, "verification on");
		check(p.cfg.requestTimeoutMs == 30000 && p.cfg.connectTimeoutMs == 10000, "timeouts 30000/10000");
		check(p.cfg.revocation == RegistryConfig::Revocation::Full, "revocation full");
	}

	void auth()
	{
		std::printf("R2 authentication\n");
		Parsed p = parse({{"schema.registry.basic.auth.user.info", "api-key:se:cret"}});
		check(p.ok && p.cfg.hasBasic && p.cfg.basicUser == "api-key" && p.cfg.basicPassword == "se:cret",
			"Basic split on the first ':'");
		p = parse({{"schema.registry.basic.auth.user.info", "user:"}});
		check(p.ok && p.cfg.basicPassword.empty(), "empty password allowed");
		p = parse({{"schema.registry.bearer.auth.token", " t0ken "}});
		check(p.ok && p.cfg.bearerToken == "t0ken" && !p.cfg.hasBasic, "Bearer token trimmed");
	}

	void errors()
	{
		std::printf("R3 validation\n");
		struct Case { const char* what; std::map<std::string, std::string> s; bool windows; const char* expect; };
		const Case cases[] = {
			{"Basic and Bearer", {{"schema.registry.basic.auth.user.info", "u:p"}, {"schema.registry.bearer.auth.token", "t"}}, false, "not both"},
			{"user info without ':'", {{"schema.registry.basic.auth.user.info", "user"}}, false, "user:password"},
			{"user info with empty user", {{"schema.registry.basic.auth.user.info", ":p"}}, false, "user:password"},
			{"CA file and PEM", {{"schema.registry.ssl.ca.location", "/ca.pem"}, {"schema.registry.ssl.ca.pem", "-----BEGIN CERTIFICATE-----"}}, false, "not both"},
			{"CA PEM without certificate", {{"schema.registry.ssl.ca.pem", "garbage"}}, false, "BEGIN CERTIFICATE"},
			{"PKCS#12 and PEM client cert", {{"schema.registry.ssl.keystore.location", "/client.p12"}, {"schema.registry.ssl.certificate.location", "/client.crt"}, {"schema.registry.ssl.key.location", "/client.key"}}, false, "not both"},
			{"PEM client cert on Windows", {{"schema.registry.ssl.certificate.location", "/client.crt"}, {"schema.registry.ssl.key.location", "/client.key"}}, true, "PKCS#12"},
			{"PEM cert without key", {{"schema.registry.ssl.certificate.location", "/client.crt"}}, false, "together"},
			{"missing CA file", {{"schema.registry.ssl.ca.location", "/nope.pem"}}, false, "not found"},
			{"missing keystore", {{"schema.registry.ssl.keystore.location", "/nope.p12"}}, true, "not found"},
			{"bad identification", {{"schema.registry.ssl.endpoint.identification.algorithm", "maybe"}}, false, "\"https\" or \"none\""},
			{"bad verification", {{"schema.registry.enable.ssl.certificate.verification", "yes"}}, false, "\"true\" or \"false\""},
			{"bad revocation", {{"schema.registry.ssl.revocation.check", "soft"}}, false, "best_effort"},
			{"zero timeout", {{"schema.registry.request.timeout.ms", "0"}}, false, "positive"},
			{"text timeout", {{"schema.registry.connect.timeout.ms", "10s"}}, false, "positive"},
		};
		for (const auto& c : cases)
		{
			Parsed p = parse(c.s, c.windows);
			check(!p.ok && has(p.error, c.expect), std::string(c.what) + ": " + p.error);
		}

		Parsed p = parse({{"schema.registry.basic.auth.user.info", "u:Secr3t"}, {"schema.registry.bearer.auth.token", "Tok3n"}});
		check(!has(p.error, "Secr3t") && !has(p.error, "Tok3n"), "R8 error text has no secrets");
	}

	void tls()
	{
		std::printf("R2 TLS settings\n");
		Parsed p = parse({{"schema.registry.ssl.ca.location", "/ca.pem"},
		                  {"schema.registry.ssl.keystore.location", "/client.p12"},
		                  {"schema.registry.ssl.keystore.password", "pw"},
		                  {"schema.registry.ssl.endpoint.identification.algorithm", "NONE"},
		                  {"schema.registry.enable.ssl.certificate.verification", "false"},
		                  {"schema.registry.ssl.revocation.check", "best_effort"},
		                  {"schema.registry.request.timeout.ms", "1500"},
		                  {"schema.registry.connect.timeout.ms", "700"}}, true);
		check(p.ok, "full PKCS#12 set valid on Windows: " + p.error);
		check(p.cfg.caLocation == "/ca.pem" && p.cfg.keystoreLocation == "/client.p12" && p.cfg.keystorePassword == "pw", "paths and password");
		check(!p.cfg.verifyHost && !p.cfg.verifyPeer, "verification off");
		check(p.cfg.revocation == RegistryConfig::Revocation::BestEffort, "revocation best_effort");
		check(p.cfg.requestTimeoutMs == 1500 && p.cfg.connectTimeoutMs == 700, "timeouts parsed");

		p = parse({{"schema.registry.ssl.certificate.location", "/client.crt"}, {"schema.registry.ssl.key.location", "/client.key"}}, false);
		check(p.ok && p.cfg.certLocation == "/client.crt", "PEM client cert valid on Linux");
		p = parse({{"schema.registry.ssl.ca.pem", "-----BEGIN CERTIFICATE-----\nMII\n-----END CERTIFICATE-----"}});
		check(p.ok && !p.cfg.caPem.empty(), "CA PEM text accepted");
	}

	void keys()
	{
		std::printf("R1/R9 keys\n");
		check(isRegistryKey("schema.registry.bearer.auth.token"), "registry key");
		check(!isRegistryKey("schema.registry.") && !isRegistryKey("ssl.ca.location"), "non-registry keys");
		check(isSecretKey("schema.registry.basic.auth.user.info") && isSecretKey("schema.registry.bearer.auth.token"), "registry secrets");
		check(isSecretKey("sasl.password") && isSecretKey("ssl.key.password") && isSecretKey("schema.registry.ssl.keystore.password"), "passwords");
		check(isSecretKey("sasl.oauthbearer.client.secret"), "OAuth client secret");
		check(!isSecretKey("sasl.username") && !isSecretKey("ssl.key.location"), "non-secrets");
	}

	void storeReference()
	{
		std::printf("Windows certificate store reference\n");
		check(isWindowsStoreReference("CurrentUser\\MY\\591CBA14") && isWindowsStoreReference("localmachine\\My\\ab"), "store references");
		check(!isWindowsStoreReference("C:\\certs\\client.p12") && !isWindowsStoreReference("CurrentUser\\MY")
			&& !isWindowsStoreReference("CurrentUser\\\\ab") && !isWindowsStoreReference("client.p12"), "not store references");
		Parsed w = parse({{"schema.registry.ssl.keystore.location", "CurrentUser\\MY\\591CBA14"}}, true);
		check(w.ok, "store reference accepted on Windows without file check: " + w.error);
		Parsed l = parse({{"schema.registry.ssl.keystore.location", "CurrentUser\\MY\\591CBA14"}}, false);
		check(!l.ok && l.error.find("not found") != std::string::npos, "store reference is a missing file on Linux");
	}

	void caProbe()
	{
		std::printf("R6 Linux CA probe\n");
		check(defaultLinuxCaBundle([](const std::string& f) { return f == "/etc/pki/tls/certs/ca-bundle.crt"; }) == "/etc/pki/tls/certs/ca-bundle.crt", "RHEL path found");
		check(defaultLinuxCaBundle([](const std::string&) { return true; }) == "/etc/ssl/certs/ca-certificates.crt", "Debian path first");
		check(defaultLinuxCaBundle([](const std::string&) { return false; }).empty(), "none found");
	}

	void hints()
	{
		std::printf("R10 hints\n");
		RegistryConfig none, basic, bearer, withCa;
		basic.hasBasic = true;
		bearer.bearerToken = "t";
		withCa.caLocation = "/ca.pem";
		check(has(registryHint("", 401, basic), "basic.auth.user.info"), "401 with Basic");
		check(has(registryHint("", 401, bearer), "bearer.auth.token"), "401 with Bearer");
		check(has(registryHint("", 401, none), "задайте"), "401 without auth");
		check(!registryHint("", 403, none).empty(), "403");
		check(has(registryHint("schannel: SEC_E_UNTRUSTED_ROOT (0x80090325)", 0, none), "schema.registry.ssl.ca.location"), "untrusted root, no CA");
		check(has(registryHint("SSL certificate problem: self-signed certificate in certificate chain", 0, withCa), "ssl.ca.pem"), "untrusted with CA set");
		check(has(registryHint("SSL: no alternative certificate subject name matches target host name '127.0.0.1'", 0, withCa), "identification.algorithm=none"), "host mismatch (OpenSSL)");
		check(has(registryHint("schannel: SEC_E_WRONG_PRINCIPAL (0x80090322)", 0, withCa), "identification.algorithm=none"), "host mismatch (schannel)");
		check(has(registryHint("SSL: certificate subject name 'kafka' does not match target hostname '127.0.0.1'", 0, withCa), "identification.algorithm=none"), "host mismatch (OpenSSL, CN only)");
		check(has(registryHint("schannel: CertFindExtension() returned no extension.", 0, withCa), "identification.algorithm=none"), "host mismatch (schannel, no SAN)");
		check(has(registryHint("schannel: CRYPT_E_NO_REVOCATION_CHECK (0x80092012)", 0, withCa), "revocation.check=best_effort"), "revocation");
		check(registryHint("Could not connect to server", 0, none).empty(), "no hint for connection refused");
	}
}

int main()
{
	defaults();
	auth();
	errors();
	tls();
	keys();
	storeReference();
	caProbe();
	hints();
	std::printf("\n%d checks, %d failures\n", g_checks, g_failures);
	return g_failures == 0 ? 0 : 1;
}
