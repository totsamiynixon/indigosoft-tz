FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG APP
WORKDIR /source
COPY Directory.Build.props Directory.Packages.props global.json ./
COPY src/ src/
COPY tests/Aggregator.IntegrationTests/Exchanges/BinanceCrashRecoveryTests.cs tests/Aggregator.IntegrationTests/Exchanges/
RUN dotnet publish src/${APP}/${APP}.csproj -c Release -o /publish

FROM mcr.microsoft.com/dotnet/aspnet:10.0
ARG APP
WORKDIR /app
COPY --from=build /publish/ ./
ENV ASPNETCORE_HTTP_PORTS=8080
# One image per host; exec passes SIGTERM directly to dotnet.
ENV APP_DLL=${APP}.dll
CMD ["sh", "-c", "exec dotnet \"$APP_DLL\""]
