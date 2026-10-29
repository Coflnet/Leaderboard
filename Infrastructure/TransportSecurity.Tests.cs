using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Coflnet.Core.Security;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using NUnit.Framework;

namespace Coflnet.Leaderboard.Infrastructure;

public class TransportSecurityTests
{
    [Test]
    public void RedisTlsPreservesAuthenticationAndConnectionOptions()
    {
        var config = Config(new()
        {
            ["REDIS:TLS:HOST"] = "redis.internal", ["REDIS:TLS:SERVER_NAME"] = "redis.example"
        });
        using var owner = new PemTlsOptions("missing-ca", "missing-cert", "missing-key");
        var options = TransportSecurity.CreateRedisOptions(config, owner);
        Assert.Multiple(() =>
        {
            Assert.That(options.User, Is.EqualTo("kept-user"));
            Assert.That(options.Password, Is.EqualTo("synthetic-test-password"));
            Assert.That(options.DefaultDatabase, Is.EqualTo(4));
            Assert.That(options.ConnectRetry, Is.EqualTo(7));
            Assert.That(options.Ssl, Is.True);
            Assert.That(options.SslHost, Is.EqualTo("redis.example"));
            Assert.That(options.EndPoints.Single(), Is.EqualTo(new DnsEndPoint("redis.internal", 6380)));
        });
        Assert.Throws<FileNotFoundException>(() => options.SslClientAuthenticationOptions!("redis.example"));
    }

    [Test]
    public void RedisTlsIsOptInAndIncompleteConfigurationFailsClosed()
    {
        Assert.That(TransportSecurity.CreateRedisOptions(Config(new()), null).Ssl, Is.False);
        var config = Config(new() { ["REDIS:TLS:HOST"] = "redis.internal" });
        Assert.Throws<InvalidOperationException>(() => TransportSecurity.CreateRedisOptions(config, null));
        Assert.Throws<InvalidOperationException>(() => PemTlsOptions.FromConfiguration(config.GetSection("REDIS:TLS")));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task NativeHttpsEnforcesConfiguredClientPolicyAndRenewsCertificate(bool requireClientCertificate)
    {
        var directory = Path.Combine(Path.GetTempPath(), "leaderboard-tls-" + Guid.NewGuid());
        Directory.CreateDirectory(directory);
        try
        {
            using var root = CreateRoot();
            using var otherRoot = CreateRoot();
            using var server = Issue(root, server: true);
            using var client = Issue(root, server: false);
            using var untrusted = Issue(otherRoot, server: false);
            File.WriteAllText(Path.Combine(directory, "ca.pem"), root.ExportCertificatePem());
            WriteCertificate(directory, "server", server);
            WriteCertificate(directory, "client", client);
            using var serverOwner = new PemTlsOptions(Path.Combine(directory, "ca.pem"),
                Path.Combine(directory, "server.pem"), Path.Combine(directory, "server.key"), serverCertificate: true);
            using var clientOwner = new PemTlsOptions(Path.Combine(directory, "ca.pem"),
                Path.Combine(directory, "client.pem"), Path.Combine(directory, "client.key"));
            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(options =>
            {
                options.Listen(IPAddress.Loopback, 0);
                options.Listen(IPAddress.Loopback, 0, listen => listen.UseHttps(new TlsHandshakeCallbackOptions
                {
                    OnConnection = _ => new(requireClientCertificate
                        ? TransportSecurity.CreateServerAuthenticationOptions(serverOwner, true)
                        : TransportSecurity.CreateServerAuthenticationOptions(serverOwner))
                }));
            });
            await using var app = builder.Build();
            app.MapGet("/probe", (HttpContext context) => context.Connection.ClientCertificate?.Thumbprint ?? "anonymous");
            await app.StartAsync();
            var addresses = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses;
            var https = addresses.Single(a => a.StartsWith("https:"));
            using (var http = new HttpClient())
                Assert.That(await http.GetStringAsync(addresses.Single(a => a.StartsWith("http:")) + "/probe"), Is.EqualTo("anonymous"));
            string? observedServer = null;
            HttpClient Connect(X509Certificate2? identity = null)
            {
                var handler = new HttpClientHandler();
                handler.ServerCertificateCustomValidationCallback = (_, certificate, chain, errors) =>
                {
                    observedServer = certificate?.Thumbprint;
                    return clientOwner.ValidateServerCertificate(this, certificate, chain, errors);
                };
                if (identity is not null) handler.ClientCertificates.Add(identity);
                return new HttpClient(handler) { BaseAddress = new Uri(https), Timeout = TimeSpan.FromSeconds(10) };
            }
            using (var anonymous = Connect())
            {
                if (requireClientCertificate)
                    Assert.ThrowsAsync<HttpRequestException>(async () => await anonymous.GetAsync("/probe"));
                else
                    Assert.That(await anonymous.GetStringAsync("/probe"), Is.EqualTo("anonymous"));
            }
            using (var trusted = Connect(client))
                Assert.That(await trusted.GetStringAsync("/probe"), Is.EqualTo(client.Thumbprint));
            using (var rejected = Connect(untrusted))
                Assert.ThrowsAsync<HttpRequestException>(async () => await rejected.GetAsync("/probe"));
            using var renewed = Issue(root, server: true);
            WriteCertificate(directory, "server", renewed);
            using (var fresh = Connect(requireClientCertificate ? client : null))
                Assert.That(await fresh.GetStringAsync("/probe"), Is.EqualTo(requireClientCertificate ? client.Thumbprint : "anonymous"));
            Assert.That(observedServer, Is.EqualTo(renewed.Thumbprint));
            await app.StopAsync();
        }
        finally { Directory.Delete(directory, true); }
    }

    private static IConfiguration Config(Dictionary<string, string?> values)
    {
        values["REDIS_HOST"] = "legacy:6379,user=kept-user,password=synthetic-test-password,defaultDatabase=4,connectRetry=7";
        return new ConfigurationBuilder().AddInMemoryCollection(values).Build();
    }

    private static void WriteCertificate(string directory, string name, X509Certificate2 certificate)
    {
        File.WriteAllText(Path.Combine(directory, name + ".pem"), certificate.ExportCertificatePem());
        using var key = certificate.GetRSAPrivateKey()!;
        File.WriteAllText(Path.Combine(directory, name + ".key"), key.ExportPkcs8PrivateKeyPem());
    }

    private static X509Certificate2 CreateRoot()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=test-root-" + Guid.NewGuid(), key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign, true));
        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(3));
    }

    private static X509Certificate2 Issue(X509Certificate2 root, bool server)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=test-leaf", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(new OidCollection
            { new(server ? "1.3.6.1.5.5.7.3.1" : "1.3.6.1.5.5.7.3.2") }, true));
        var san = new SubjectAlternativeNameBuilder();
        san.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(san.Build());
        using var certificate = request.Create(root, DateTimeOffset.UtcNow.AddMinutes(-1),
            DateTimeOffset.UtcNow.AddDays(1), RandomNumberGenerator.GetBytes(16));
        return certificate.CopyWithPrivateKey(key);
    }
}
