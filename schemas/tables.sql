CREATE TABLE IF NOT EXISTS Cars (
    car_id INT NOT NULL,
    prix_id INT NOT NULL,

    rpm INT NOT NULL,
    speed INT NOT NULL,
    gear INT NOT NULL,
    throttle INT NOT NULL,
    brake BOOL NOT NULL,
    drs INT NOT NULL,
    timestamp INTERVAL NOT NULL,

    PRIMARY KEY (car_id, prix_id)
)

CREATE TABLE IF NOT EXISTS Prixs (
    id INT PRIMARY KEY,

    name TEXT NOT NULL,
    location TEXT NOT NULL,
    t0_date TIMESTAMP NOT NULL,
)

CREATE TABLE IF NOT EXISTS Weather (
    id INT NOT NULL,
    prix_id INT NOT NULL,

    air_temperature FLOAT NOT NULL,
    humidity FLOAT NOT NULL,
    pressure FLOAT NOT NULL,
    rainfall BOOL NOT NULL,
    track_temperature FLOAT NOT NULL,
    wind_direction INT NULL NULL,
    wind_speed FLOAT NOT NULL,
    timestamp TIMESTMP NOT NULL,

    PRIMARY KEY (prix_id, id)
)
