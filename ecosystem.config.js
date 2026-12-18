module.exports = {
  apps : [
    {
      name: "mac-nas-sync-daemon",
      script: "mac_sync_daemon.py",
      
      // Look inside the .venv for the python executable!
      interpreter: "./.venv/bin/python",
      
      watch: false,
      autorestart: true,
      max_restarts: 15,
      restart_delay: 5000,
      
      error_file: "logs/daemon-error.log",
      out_file: "logs/daemon-out.log",
      time: true,
      
      env: {
        NODE_ENV: "production",
      }
    }
  ]
}
