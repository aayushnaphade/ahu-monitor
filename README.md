# AHU monitor

A view-only history page for an air handling unit: return air temperature, fan speed and power.

- A scheduled workflow reads one status message about every 15 minutes, adds it to a SQLite file and republishes the page.
- The history file is kept as an asset of the `data` release.
- The page reads the database in the browser with sql.js. The page itself cannot control the unit.
- The setpoint (22 to 27 °C) is changed with the "Change setpoint" workflow, which only people with write access can run.
- Broker settings are held in the repository secret `MQTT_SETTINGS`, the command key in `AHU_CMD_KEY`.

GitHub can delay scheduled runs, and it switches schedules off after 60 days without repository activity.
