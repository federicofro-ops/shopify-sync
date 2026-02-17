<?php
/**
 * Dati veicoli hardcoded: Marca → Modelli → Anni
 */

if ( ! defined( 'ABSPATH' ) ) {
    exit;
}

class VPS_Vehicle_Data {

    /**
     * Restituisce l'elenco completo di marche, modelli e anni.
     *
     * Struttura: array( 'Marca' => array( 'Modello' => array( anno1, anno2, ... ) ) )
     */
    public static function get_all() {
        return array(

            /* ── ALFA ROMEO ────────────────────────────────── */
            'Alfa Romeo' => array(
                'Giulietta'    => self::range( 2010, 2024 ),
                'Giulia'       => self::range( 2016, 2025 ),
                'Stelvio'      => self::range( 2017, 2025 ),
                'Tonale'       => self::range( 2022, 2025 ),
                'MiTo'         => self::range( 2008, 2018 ),
                '159'          => self::range( 2005, 2011 ),
                '147'          => self::range( 2000, 2010 ),
                '156'          => self::range( 1997, 2007 ),
                'GT'           => self::range( 2003, 2010 ),
                'Brera'        => self::range( 2006, 2010 ),
                'Spider'       => self::range( 2006, 2010 ),
                '4C'           => self::range( 2013, 2020 ),
            ),

            /* ── AUDI ──────────────────────────────────────── */
            'Audi' => array(
                'A1'           => self::range( 2010, 2025 ),
                'A3'           => self::range( 1996, 2025 ),
                'A4'           => self::range( 1994, 2025 ),
                'A5'           => self::range( 2007, 2025 ),
                'A6'           => self::range( 1994, 2025 ),
                'A7'           => self::range( 2010, 2025 ),
                'A8'           => self::range( 1994, 2025 ),
                'Q2'           => self::range( 2016, 2025 ),
                'Q3'           => self::range( 2011, 2025 ),
                'Q5'           => self::range( 2008, 2025 ),
                'Q7'           => self::range( 2006, 2025 ),
                'Q8'           => self::range( 2018, 2025 ),
                'TT'           => self::range( 1998, 2023 ),
                'e-tron'       => self::range( 2019, 2025 ),
                'e-tron GT'    => self::range( 2021, 2025 ),
                'RS3'          => self::range( 2011, 2025 ),
                'RS4'          => self::range( 2006, 2025 ),
                'RS5'          => self::range( 2010, 2025 ),
                'RS6'          => self::range( 2002, 2025 ),
                'S3'           => self::range( 2006, 2025 ),
                'S4'           => self::range( 1997, 2025 ),
                'S5'           => self::range( 2007, 2025 ),
            ),

            /* ── BMW ───────────────────────────────────────── */
            'BMW' => array(
                'Serie 1'      => self::range( 2004, 2025 ),
                'Serie 2'      => self::range( 2014, 2025 ),
                'Serie 3'      => self::range( 1990, 2025 ),
                'Serie 4'      => self::range( 2013, 2025 ),
                'Serie 5'      => self::range( 1995, 2025 ),
                'Serie 6'      => self::range( 2003, 2018 ),
                'Serie 7'      => self::range( 2001, 2025 ),
                'Serie 8'      => self::range( 2018, 2025 ),
                'X1'           => self::range( 2009, 2025 ),
                'X2'           => self::range( 2018, 2025 ),
                'X3'           => self::range( 2003, 2025 ),
                'X4'           => self::range( 2014, 2025 ),
                'X5'           => self::range( 2000, 2025 ),
                'X6'           => self::range( 2008, 2025 ),
                'X7'           => self::range( 2019, 2025 ),
                'Z4'           => self::range( 2002, 2025 ),
                'i3'           => self::range( 2013, 2022 ),
                'i4'           => self::range( 2021, 2025 ),
                'iX'           => self::range( 2021, 2025 ),
                'iX3'          => self::range( 2020, 2025 ),
                'M3'           => self::range( 2000, 2025 ),
                'M4'           => self::range( 2014, 2025 ),
                'M5'           => self::range( 2005, 2025 ),
            ),

            /* ── CITROEN ───────────────────────────────────── */
            'Citroën' => array(
                'C1'           => self::range( 2005, 2022 ),
                'C3'           => self::range( 2002, 2025 ),
                'C3 Aircross'  => self::range( 2017, 2025 ),
                'C4'           => self::range( 2004, 2025 ),
                'C4 Cactus'    => self::range( 2014, 2020 ),
                'C5'           => self::range( 2001, 2017 ),
                'C5 Aircross'  => self::range( 2018, 2025 ),
                'C5 X'         => self::range( 2022, 2025 ),
                'Berlingo'     => self::range( 1996, 2025 ),
                'DS3'          => self::range( 2010, 2019 ),
                'DS4'          => self::range( 2011, 2018 ),
                'DS5'          => self::range( 2011, 2018 ),
                'Jumpy'        => self::range( 2007, 2025 ),
                'SpaceTourer'  => self::range( 2016, 2025 ),
            ),

            /* ── DACIA ─────────────────────────────────────── */
            'Dacia' => array(
                'Sandero'      => self::range( 2008, 2025 ),
                'Sandero Stepway' => self::range( 2009, 2025 ),
                'Duster'       => self::range( 2010, 2025 ),
                'Logan'        => self::range( 2004, 2025 ),
                'Logan MCV'    => self::range( 2006, 2022 ),
                'Spring'       => self::range( 2021, 2025 ),
                'Jogger'       => self::range( 2022, 2025 ),
                'Dokker'       => self::range( 2012, 2021 ),
                'Lodgy'        => self::range( 2012, 2022 ),
            ),

            /* ── DS ────────────────────────────────────────── */
            'DS' => array(
                'DS 3 Crossback' => self::range( 2019, 2025 ),
                'DS 4'           => self::range( 2021, 2025 ),
                'DS 7'           => self::range( 2017, 2025 ),
                'DS 9'           => self::range( 2020, 2025 ),
            ),

            /* ── FIAT ──────────────────────────────────────── */
            'Fiat' => array(
                'Panda'        => self::range( 2003, 2025 ),
                '500'          => self::range( 2007, 2025 ),
                '500X'         => self::range( 2014, 2025 ),
                '500L'         => self::range( 2012, 2025 ),
                '500e'         => self::range( 2020, 2025 ),
                'Tipo'         => self::range( 2015, 2025 ),
                'Punto'        => self::range( 1999, 2018 ),
                'Grande Punto' => self::range( 2005, 2012 ),
                'Punto Evo'    => self::range( 2009, 2012 ),
                'Bravo'        => self::range( 2007, 2014 ),
                'Doblo'        => self::range( 2001, 2025 ),
                'Qubo'         => self::range( 2008, 2020 ),
                'Fiorino'      => self::range( 2007, 2022 ),
                'Ducato'       => self::range( 2006, 2025 ),
                'Freemont'     => self::range( 2011, 2016 ),
                'Croma'        => self::range( 2005, 2010 ),
                'Stilo'        => self::range( 2001, 2007 ),
                '600e'         => self::range( 2024, 2025 ),
            ),

            /* ── FORD ──────────────────────────────────────── */
            'Ford' => array(
                'Fiesta'       => self::range( 2002, 2023 ),
                'Focus'        => self::range( 1998, 2025 ),
                'Mondeo'       => self::range( 2000, 2022 ),
                'Kuga'         => self::range( 2008, 2025 ),
                'Puma'         => self::range( 2019, 2025 ),
                'EcoSport'     => self::range( 2013, 2022 ),
                'Explorer'     => self::range( 2019, 2025 ),
                'Mustang'      => self::range( 2015, 2025 ),
                'Mustang Mach-E' => self::range( 2021, 2025 ),
                'Galaxy'       => self::range( 2006, 2019 ),
                'S-Max'        => self::range( 2006, 2023 ),
                'C-Max'        => self::range( 2003, 2019 ),
                'B-Max'        => self::range( 2012, 2017 ),
                'Ka'           => self::range( 2008, 2016 ),
                'Ka+'          => self::range( 2016, 2020 ),
                'Transit'      => self::range( 2006, 2025 ),
                'Transit Connect' => self::range( 2002, 2025 ),
                'Transit Custom'  => self::range( 2012, 2025 ),
                'Ranger'       => self::range( 2012, 2025 ),
            ),

            /* ── HONDA ─────────────────────────────────────── */
            'Honda' => array(
                'Civic'        => self::range( 2001, 2025 ),
                'Jazz'         => self::range( 2002, 2025 ),
                'CR-V'         => self::range( 2002, 2025 ),
                'HR-V'         => self::range( 2015, 2025 ),
                'ZR-V'         => self::range( 2023, 2025 ),
                'e:Ny1'        => self::range( 2023, 2025 ),
                'Honda e'      => self::range( 2020, 2024 ),
                'Accord'       => self::range( 2003, 2015 ),
                'CR-Z'         => self::range( 2010, 2016 ),
            ),

            /* ── HYUNDAI ───────────────────────────────────── */
            'Hyundai' => array(
                'i10'          => self::range( 2008, 2025 ),
                'i20'          => self::range( 2008, 2025 ),
                'i30'          => self::range( 2007, 2025 ),
                'i40'          => self::range( 2011, 2019 ),
                'Kona'         => self::range( 2017, 2025 ),
                'Kona Electric' => self::range( 2018, 2025 ),
                'Tucson'       => self::range( 2004, 2025 ),
                'Santa Fe'     => self::range( 2006, 2025 ),
                'Bayon'        => self::range( 2021, 2025 ),
                'IONIQ'        => self::range( 2016, 2022 ),
                'IONIQ 5'      => self::range( 2021, 2025 ),
                'IONIQ 6'      => self::range( 2023, 2025 ),
                'ix20'         => self::range( 2010, 2019 ),
                'ix35'         => self::range( 2010, 2015 ),
            ),

            /* ── JEEP ──────────────────────────────────────── */
            'Jeep' => array(
                'Renegade'     => self::range( 2014, 2025 ),
                'Compass'      => self::range( 2017, 2025 ),
                'Cherokee'     => self::range( 2014, 2023 ),
                'Grand Cherokee' => self::range( 2005, 2025 ),
                'Wrangler'     => self::range( 2007, 2025 ),
                'Avenger'      => self::range( 2023, 2025 ),
                'Gladiator'    => self::range( 2020, 2025 ),
            ),

            /* ── KIA ───────────────────────────────────────── */
            'Kia' => array(
                'Picanto'      => self::range( 2004, 2025 ),
                'Rio'          => self::range( 2005, 2025 ),
                'Ceed'         => self::range( 2006, 2025 ),
                'ProCeed'      => self::range( 2019, 2025 ),
                'XCeed'        => self::range( 2019, 2025 ),
                'Sportage'     => self::range( 2004, 2025 ),
                'Sorento'      => self::range( 2006, 2025 ),
                'Niro'         => self::range( 2016, 2025 ),
                'EV6'          => self::range( 2021, 2025 ),
                'EV9'          => self::range( 2024, 2025 ),
                'Stonic'       => self::range( 2017, 2025 ),
                'Stinger'      => self::range( 2017, 2023 ),
                'Venga'        => self::range( 2010, 2019 ),
                'Carens'       => self::range( 2006, 2019 ),
            ),

            /* ── LANCIA ────────────────────────────────────── */
            'Lancia' => array(
                'Ypsilon'      => self::range( 2003, 2025 ),
                'Delta'        => self::range( 2008, 2014 ),
                'Musa'         => self::range( 2004, 2012 ),
                'Nuova Ypsilon' => self::range( 2024, 2025 ),
            ),

            /* ── LAND ROVER ────────────────────────────────── */
            'Land Rover' => array(
                'Range Rover'       => self::range( 2002, 2025 ),
                'Range Rover Sport' => self::range( 2005, 2025 ),
                'Range Rover Evoque' => self::range( 2011, 2025 ),
                'Range Rover Velar' => self::range( 2017, 2025 ),
                'Discovery'         => self::range( 2004, 2025 ),
                'Discovery Sport'   => self::range( 2015, 2025 ),
                'Defender'          => self::range( 2020, 2025 ),
                'Freelander 2'      => self::range( 2006, 2014 ),
            ),

            /* ── MAZDA ─────────────────────────────────────── */
            'Mazda' => array(
                'Mazda2'       => self::range( 2007, 2025 ),
                'Mazda3'       => self::range( 2003, 2025 ),
                'Mazda6'       => self::range( 2002, 2023 ),
                'CX-3'         => self::range( 2015, 2025 ),
                'CX-30'        => self::range( 2019, 2025 ),
                'CX-5'         => self::range( 2012, 2025 ),
                'CX-60'        => self::range( 2022, 2025 ),
                'MX-5'         => self::range( 2005, 2025 ),
                'MX-30'        => self::range( 2020, 2025 ),
            ),

            /* ── MERCEDES-BENZ ─────────────────────────────── */
            'Mercedes-Benz' => array(
                'Classe A'     => self::range( 1997, 2025 ),
                'Classe B'     => self::range( 2005, 2025 ),
                'Classe C'     => self::range( 2000, 2025 ),
                'Classe E'     => self::range( 2002, 2025 ),
                'Classe S'     => self::range( 2005, 2025 ),
                'CLA'          => self::range( 2013, 2025 ),
                'CLS'          => self::range( 2004, 2025 ),
                'GLA'          => self::range( 2013, 2025 ),
                'GLB'          => self::range( 2019, 2025 ),
                'GLC'          => self::range( 2015, 2025 ),
                'GLE'          => self::range( 2015, 2025 ),
                'GLS'          => self::range( 2016, 2025 ),
                'Classe G'     => self::range( 2000, 2025 ),
                'AMG GT'       => self::range( 2015, 2025 ),
                'EQA'          => self::range( 2021, 2025 ),
                'EQB'          => self::range( 2021, 2025 ),
                'EQC'          => self::range( 2019, 2023 ),
                'EQE'          => self::range( 2022, 2025 ),
                'EQS'          => self::range( 2021, 2025 ),
                'Vito'         => self::range( 2003, 2025 ),
                'Sprinter'     => self::range( 2006, 2025 ),
                'Classe V'     => self::range( 2014, 2025 ),
            ),

            /* ── MINI ──────────────────────────────────────── */
            'MINI' => array(
                'Cooper'       => self::range( 2001, 2025 ),
                'Cooper S'     => self::range( 2002, 2025 ),
                'Clubman'      => self::range( 2007, 2025 ),
                'Countryman'   => self::range( 2010, 2025 ),
                'Cabrio'       => self::range( 2004, 2025 ),
                'Paceman'      => self::range( 2012, 2016 ),
                'Cooper SE'    => self::range( 2020, 2025 ),
            ),

            /* ── MITSUBISHI ────────────────────────────────── */
            'Mitsubishi' => array(
                'ASX'          => self::range( 2010, 2025 ),
                'Eclipse Cross' => self::range( 2017, 2025 ),
                'Outlander'    => self::range( 2007, 2025 ),
                'L200'         => self::range( 2006, 2025 ),
                'Space Star'   => self::range( 2012, 2025 ),
                'Pajero'       => self::range( 2006, 2021 ),
            ),

            /* ── NISSAN ────────────────────────────────────── */
            'Nissan' => array(
                'Micra'        => self::range( 2003, 2025 ),
                'Juke'         => self::range( 2010, 2025 ),
                'Qashqai'      => self::range( 2006, 2025 ),
                'X-Trail'      => self::range( 2001, 2025 ),
                'Leaf'         => self::range( 2010, 2025 ),
                'Ariya'        => self::range( 2022, 2025 ),
                'Note'         => self::range( 2006, 2020 ),
                'Pulsar'       => self::range( 2014, 2018 ),
                'Navara'       => self::range( 2005, 2025 ),
                'NV200'        => self::range( 2010, 2022 ),
                'NV300'        => self::range( 2016, 2025 ),
                '370Z'         => self::range( 2009, 2020 ),
                'GT-R'         => self::range( 2009, 2024 ),
                'Townstar'     => self::range( 2022, 2025 ),
            ),

            /* ── OPEL ──────────────────────────────────────── */
            'Opel' => array(
                'Corsa'        => self::range( 2000, 2025 ),
                'Astra'        => self::range( 1998, 2025 ),
                'Mokka'        => self::range( 2012, 2025 ),
                'Crossland'    => self::range( 2017, 2025 ),
                'Grandland'    => self::range( 2017, 2025 ),
                'Insignia'     => self::range( 2008, 2022 ),
                'Zafira'       => self::range( 2005, 2019 ),
                'Zafira Life'  => self::range( 2019, 2025 ),
                'Meriva'       => self::range( 2003, 2017 ),
                'Adam'         => self::range( 2013, 2019 ),
                'Karl'         => self::range( 2015, 2019 ),
                'Combo'        => self::range( 2012, 2025 ),
                'Vivaro'       => self::range( 2001, 2025 ),
                'Movano'       => self::range( 2003, 2025 ),
            ),

            /* ── PEUGEOT ───────────────────────────────────── */
            'Peugeot' => array(
                '108'          => self::range( 2014, 2022 ),
                '208'          => self::range( 2012, 2025 ),
                '2008'         => self::range( 2013, 2025 ),
                '308'          => self::range( 2007, 2025 ),
                '3008'         => self::range( 2009, 2025 ),
                '408'          => self::range( 2022, 2025 ),
                '508'          => self::range( 2010, 2025 ),
                '5008'         => self::range( 2009, 2025 ),
                'Rifter'       => self::range( 2018, 2025 ),
                'Partner'      => self::range( 2008, 2018 ),
                'Expert'       => self::range( 2007, 2025 ),
                'Traveller'    => self::range( 2016, 2025 ),
                'Boxer'        => self::range( 2006, 2025 ),
                'e-208'        => self::range( 2019, 2025 ),
                'e-2008'       => self::range( 2020, 2025 ),
            ),

            /* ── RENAULT ───────────────────────────────────── */
            'Renault' => array(
                'Clio'         => self::range( 1998, 2025 ),
                'Captur'       => self::range( 2013, 2025 ),
                'Megane'       => self::range( 2002, 2023 ),
                'Megane E-Tech' => self::range( 2022, 2025 ),
                'Scenic'       => self::range( 2003, 2025 ),
                'Kadjar'       => self::range( 2015, 2022 ),
                'Austral'      => self::range( 2022, 2025 ),
                'Arkana'       => self::range( 2021, 2025 ),
                'Koleos'       => self::range( 2008, 2024 ),
                'Talisman'     => self::range( 2015, 2022 ),
                'Twingo'       => self::range( 1993, 2024 ),
                'Espace'       => self::range( 2002, 2025 ),
                'ZOE'          => self::range( 2012, 2024 ),
                'Kangoo'       => self::range( 2008, 2025 ),
                'Trafic'       => self::range( 2001, 2025 ),
                'Master'       => self::range( 2003, 2025 ),
                'Rafale'       => self::range( 2024, 2025 ),
            ),

            /* ── SEAT ──────────────────────────────────────── */
            'Seat' => array(
                'Ibiza'        => self::range( 2002, 2025 ),
                'Leon'         => self::range( 2005, 2025 ),
                'Arona'        => self::range( 2017, 2025 ),
                'Ateca'        => self::range( 2016, 2025 ),
                'Tarraco'      => self::range( 2018, 2025 ),
                'Alhambra'     => self::range( 2010, 2020 ),
                'Toledo'       => self::range( 2004, 2019 ),
                'Mii'          => self::range( 2012, 2020 ),
            ),

            /* ── CUPRA ─────────────────────────────────────── */
            'Cupra' => array(
                'Formentor'    => self::range( 2020, 2025 ),
                'Leon'         => self::range( 2020, 2025 ),
                'Born'         => self::range( 2021, 2025 ),
                'Ateca'        => self::range( 2020, 2025 ),
                'Tavascan'     => self::range( 2024, 2025 ),
            ),

            /* ── SKODA ─────────────────────────────────────── */
            'Škoda' => array(
                'Fabia'        => self::range( 2000, 2025 ),
                'Octavia'      => self::range( 1996, 2025 ),
                'Superb'       => self::range( 2008, 2025 ),
                'Kamiq'        => self::range( 2019, 2025 ),
                'Karoq'        => self::range( 2017, 2025 ),
                'Kodiaq'       => self::range( 2016, 2025 ),
                'Scala'        => self::range( 2019, 2025 ),
                'Enyaq'        => self::range( 2021, 2025 ),
                'Rapid'        => self::range( 2012, 2019 ),
                'Citigo'       => self::range( 2012, 2020 ),
                'Yeti'         => self::range( 2009, 2017 ),
                'Roomster'     => self::range( 2006, 2015 ),
            ),

            /* ── SMART ─────────────────────────────────────── */
            'Smart' => array(
                'Fortwo'       => self::range( 1998, 2024 ),
                'Forfour'      => self::range( 2004, 2024 ),
                'EQ Fortwo'    => self::range( 2018, 2024 ),
                'EQ Forfour'   => self::range( 2018, 2024 ),
                '#1'           => self::range( 2023, 2025 ),
                '#3'           => self::range( 2024, 2025 ),
            ),

            /* ── SUBARU ────────────────────────────────────── */
            'Subaru' => array(
                'Impreza'      => self::range( 2007, 2025 ),
                'XV'           => self::range( 2012, 2025 ),
                'Forester'     => self::range( 2008, 2025 ),
                'Outback'      => self::range( 2003, 2025 ),
                'Levorg'       => self::range( 2015, 2025 ),
                'BRZ'          => self::range( 2012, 2025 ),
                'WRX'          => self::range( 2014, 2025 ),
                'Solterra'     => self::range( 2022, 2025 ),
            ),

            /* ── SUZUKI ────────────────────────────────────── */
            'Suzuki' => array(
                'Swift'        => self::range( 2005, 2025 ),
                'Ignis'        => self::range( 2016, 2025 ),
                'Vitara'       => self::range( 2015, 2025 ),
                'S-Cross'      => self::range( 2013, 2025 ),
                'Jimny'        => self::range( 1998, 2025 ),
                'Baleno'       => self::range( 2016, 2024 ),
                'SX4 S-Cross'  => self::range( 2013, 2021 ),
                'Across'       => self::range( 2020, 2025 ),
                'Swace'        => self::range( 2020, 2025 ),
            ),

            /* ── TESLA ─────────────────────────────────────── */
            'Tesla' => array(
                'Model 3'      => self::range( 2019, 2025 ),
                'Model Y'      => self::range( 2021, 2025 ),
                'Model S'      => self::range( 2013, 2025 ),
                'Model X'      => self::range( 2016, 2025 ),
            ),

            /* ── TOYOTA ────────────────────────────────────── */
            'Toyota' => array(
                'Aygo'         => self::range( 2005, 2023 ),
                'Aygo X'       => self::range( 2022, 2025 ),
                'Yaris'        => self::range( 1999, 2025 ),
                'Yaris Cross'  => self::range( 2021, 2025 ),
                'Corolla'      => self::range( 2002, 2025 ),
                'Camry'        => self::range( 2019, 2025 ),
                'C-HR'         => self::range( 2016, 2025 ),
                'RAV4'         => self::range( 2000, 2025 ),
                'Highlander'   => self::range( 2021, 2025 ),
                'Land Cruiser' => self::range( 2003, 2025 ),
                'Hilux'        => self::range( 2005, 2025 ),
                'Proace'       => self::range( 2013, 2025 ),
                'Proace City'  => self::range( 2019, 2025 ),
                'Supra'        => self::range( 2019, 2025 ),
                'GR86'         => self::range( 2022, 2025 ),
                'bZ4X'         => self::range( 2022, 2025 ),
                'Prius'        => self::range( 2004, 2025 ),
                'Verso'        => self::range( 2009, 2018 ),
                'Auris'        => self::range( 2006, 2018 ),
            ),

            /* ── VOLKSWAGEN ────────────────────────────────── */
            'Volkswagen' => array(
                'Polo'         => self::range( 2001, 2025 ),
                'Golf'         => self::range( 1997, 2025 ),
                'Golf Plus'    => self::range( 2005, 2014 ),
                'Golf Sportsvan' => self::range( 2014, 2020 ),
                'ID.3'         => self::range( 2020, 2025 ),
                'ID.4'         => self::range( 2021, 2025 ),
                'ID.5'         => self::range( 2022, 2025 ),
                'ID.7'         => self::range( 2023, 2025 ),
                'ID. Buzz'     => self::range( 2022, 2025 ),
                'Passat'       => self::range( 1996, 2025 ),
                'Arteon'       => self::range( 2017, 2025 ),
                'T-Cross'      => self::range( 2019, 2025 ),
                'T-Roc'        => self::range( 2017, 2025 ),
                'Tiguan'       => self::range( 2007, 2025 ),
                'Touareg'      => self::range( 2002, 2025 ),
                'Touran'       => self::range( 2003, 2025 ),
                'Tiguan Allspace' => self::range( 2017, 2024 ),
                'Taigo'        => self::range( 2022, 2025 ),
                'Up!'          => self::range( 2011, 2023 ),
                'Caddy'        => self::range( 2004, 2025 ),
                'Transporter'  => self::range( 2003, 2025 ),
                'Multivan'     => self::range( 2003, 2025 ),
                'Crafter'      => self::range( 2006, 2025 ),
                'Amarok'       => self::range( 2010, 2025 ),
                'Scirocco'     => self::range( 2008, 2017 ),
            ),

            /* ── VOLVO ─────────────────────────────────────── */
            'Volvo' => array(
                'V40'          => self::range( 2012, 2019 ),
                'V60'          => self::range( 2010, 2025 ),
                'V90'          => self::range( 2016, 2025 ),
                'S60'          => self::range( 2010, 2025 ),
                'S90'          => self::range( 2016, 2025 ),
                'XC40'         => self::range( 2017, 2025 ),
                'XC60'         => self::range( 2008, 2025 ),
                'XC90'         => self::range( 2002, 2025 ),
                'C40'          => self::range( 2021, 2025 ),
                'EX30'         => self::range( 2024, 2025 ),
                'EX90'         => self::range( 2024, 2025 ),
            ),

            /* ── PORSCHE ───────────────────────────────────── */
            'Porsche' => array(
                '911'          => self::range( 1997, 2025 ),
                'Cayenne'      => self::range( 2003, 2025 ),
                'Macan'        => self::range( 2014, 2025 ),
                'Panamera'     => self::range( 2009, 2025 ),
                'Taycan'       => self::range( 2020, 2025 ),
                'Boxster'      => self::range( 1996, 2025 ),
                'Cayman'       => self::range( 2005, 2025 ),
                '718 Boxster'  => self::range( 2016, 2025 ),
                '718 Cayman'   => self::range( 2016, 2025 ),
            ),

            /* ── MASERATI ──────────────────────────────────── */
            'Maserati' => array(
                'Ghibli'       => self::range( 2013, 2025 ),
                'Levante'      => self::range( 2016, 2025 ),
                'Quattroporte' => self::range( 2004, 2025 ),
                'GranTurismo'  => self::range( 2007, 2025 ),
                'MC20'         => self::range( 2021, 2025 ),
                'Grecale'      => self::range( 2022, 2025 ),
            ),

            /* ── FERRARI ───────────────────────────────────── */
            'Ferrari' => array(
                '488 GTB'      => self::range( 2015, 2019 ),
                '488 Spider'   => self::range( 2015, 2019 ),
                'F8 Tributo'   => self::range( 2019, 2025 ),
                'Roma'         => self::range( 2020, 2025 ),
                'Portofino'    => self::range( 2017, 2025 ),
                'SF90 Stradale' => self::range( 2020, 2025 ),
                '296 GTB'      => self::range( 2022, 2025 ),
                '812'          => self::range( 2017, 2025 ),
                'Purosangue'   => self::range( 2023, 2025 ),
            ),

            /* ── LAMBORGHINI ───────────────────────────────── */
            'Lamborghini' => array(
                'Urus'         => self::range( 2018, 2025 ),
                'Huracan'      => self::range( 2014, 2025 ),
                'Aventador'    => self::range( 2011, 2022 ),
                'Revuelto'     => self::range( 2024, 2025 ),
            ),

            /* ── JAGUAR ────────────────────────────────────── */
            'Jaguar' => array(
                'XE'           => self::range( 2015, 2025 ),
                'XF'           => self::range( 2008, 2025 ),
                'F-Pace'       => self::range( 2016, 2025 ),
                'E-Pace'       => self::range( 2017, 2025 ),
                'I-Pace'       => self::range( 2018, 2025 ),
                'F-Type'       => self::range( 2013, 2024 ),
            ),

            /* ── LEXUS ─────────────────────────────────────── */
            'Lexus' => array(
                'CT'           => self::range( 2011, 2022 ),
                'IS'           => self::range( 2005, 2025 ),
                'ES'           => self::range( 2018, 2025 ),
                'UX'           => self::range( 2018, 2025 ),
                'NX'           => self::range( 2014, 2025 ),
                'RX'           => self::range( 2003, 2025 ),
                'LC'           => self::range( 2017, 2025 ),
                'LS'           => self::range( 2006, 2025 ),
                'RZ'           => self::range( 2023, 2025 ),
                'LBX'          => self::range( 2024, 2025 ),
            ),

            /* ── PEUGEOT MOTO / SCOOTER ────────────────────── */
            /* (Aggiungi marche moto se necessario) */

        );
    }

    /**
     * Helper: genera array di anni dal-al (stringhe).
     */
    private static function range( int $from, int $to ): array {
        $years = array();
        for ( $y = $to; $y >= $from; $y-- ) {
            $years[] = (string) $y;
        }
        return $years;
    }
}
