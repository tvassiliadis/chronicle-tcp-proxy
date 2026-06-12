package com.example.proxy;

public class ProxyMain {
    public static void main(String[] args) throws Exception {
        ProxyConfig config = ProxyConfig.fromArgs(args);
        TcpProxyServer server = new TcpProxyServer(config);
        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "shutdown"));
        server.start();
    }
}
