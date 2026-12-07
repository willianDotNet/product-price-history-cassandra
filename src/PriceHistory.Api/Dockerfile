FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY ProductPriceHistory.slnx ./
COPY src/PriceHistory.Domain/PriceHistory.Domain.csproj src/PriceHistory.Domain/
COPY src/PriceHistory.Infrastructure/PriceHistory.Infrastructure.csproj src/PriceHistory.Infrastructure/
COPY src/PriceHistory.Api/PriceHistory.Api.csproj src/PriceHistory.Api/
RUN dotnet restore src/PriceHistory.Api/PriceHistory.Api.csproj

COPY src/ src/
RUN dotnet publish src/PriceHistory.Api/PriceHistory.Api.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .
EXPOSE 8080
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "PriceHistory.Api.dll"]
