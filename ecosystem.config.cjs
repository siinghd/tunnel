module.exports = {
  apps: [
    {
      name: "htunnel",
      script: "/home/deploy/tunnel/bin/htunnel-server",
      cwd: "/home/deploy/tunnel",
      max_memory_restart: "128M",
      watch: false,
      autorestart: true,
      max_restarts: 10,
    },
  ],
};
