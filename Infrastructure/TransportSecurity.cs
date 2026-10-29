using System.Security.Authentication;
using Coflnet.Core.Security;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using StackExchange.Redis;

namespace Coflnet.Leaderboard.Infrastructure;

internal static class TransportSecurity
{
    public static void AddTransportSecurity(this WebApplicationBuilder builder)
    {
        var redisTls = builder.Configuration.GetSection("REDIS:TLS");
        if (redisTls.Exists())
            builder.Services.AddKeyedSingleton<PemTlsOptions>("REDIS", (_, _) => PemTlsOptions.FromConfiguration(redisTls));
        builder.Services.AddSingleton(p => ConnectionMultiplexer.Connect(CreateRedisOptions(builder.Configuration,
            p.GetKeyedService<PemTlsOptions>("REDIS"))));

        var httpsTls = builder.Configuration.GetSection("HTTPS:TLS");
        if (!httpsTls.Exists()) return;
        builder.Services.AddKeyedSingleton<PemTlsOptions>("HTTPS", (_, _) =>
            PemTlsOptions.FromConfiguration(httpsTls, serverCertificate: true));
        builder.WebHost.ConfigureKestrel(options =>
        {
            options.ListenAnyIP(8000);
            options.ListenAnyIP(8443, listen => listen.UseHttps(new TlsHandshakeCallbackOptions
            {
                OnConnection = context =>
                {
                    var owner = options.ApplicationServices.GetRequiredKeyedService<PemTlsOptions>("HTTPS");
                    return new(CreateServerAuthenticationOptions(owner, httpsTls.GetValue<bool>("REQUIRE_CLIENT_CERTIFICATE")));
                }
            }));
        });
    }

    internal static ConfigurationOptions CreateRedisOptions(IConfiguration configuration, PemTlsOptions? tls)
    {
        var options = ConfigurationOptions.Parse(configuration["REDIS_HOST"]
            ?? throw new InvalidOperationException("REDIS_HOST must be configured."));
        var section = configuration.GetSection("REDIS:TLS");
        if (!section.Exists()) return options;
        if (tls is null) throw new InvalidOperationException("REDIS:TLS credentials must be configured.");
        var host = section["HOST"];
        if (string.IsNullOrWhiteSpace(host)) throw new InvalidOperationException("REDIS:TLS:HOST must be configured.");
        options.EndPoints.Clear();
        options.EndPoints.Add(host, section.GetValue<int?>("PORT") ?? 6380);
        options.Ssl = true;
        options.SslHost = string.IsNullOrWhiteSpace(section["SERVER_NAME"]) ? host : section["SERVER_NAME"];
        options.SslClientAuthenticationOptions = name => tls.CreateClientAuthenticationOptions(options.SslHost ?? name);
        return options;
    }

    internal static System.Net.Security.SslServerAuthenticationOptions CreateServerAuthenticationOptions(PemTlsOptions owner, bool requireClientCertificate = false) => new()
    {
        ServerCertificateContext = owner.GetCertificateContext(),
        EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
        ClientCertificateRequired = true,
        RemoteCertificateValidationCallback = (sender, certificate, chain, errors) =>
            certificate is null ? !requireClientCertificate : owner.ValidateClientCertificate(sender, certificate, chain, errors)
    };
}
