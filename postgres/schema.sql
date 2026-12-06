CREATE TABLE gld_daily_city (
    city           text NOT NULL,
    d              date NOT NULL,
    pm25_mean      double precision,
    pm25_max       double precision,
    aqi_max        double precision,
    wind_mean      double precision,
    rh_mean        double precision,
    t_min          double precision,
    rain_sum       double precision,
    n_hours        integer,
    unhealthy      integer,
    unhealthy_next integer,
    PRIMARY KEY (city, d)
);
