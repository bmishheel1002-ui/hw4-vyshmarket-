FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /source
COPY OrdersService.csproj ./
RUN dotnet restore OrdersService.csproj
COPY . ./
RUN dotnet publish OrdersService.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish ./
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "OrdersService.dll"]
