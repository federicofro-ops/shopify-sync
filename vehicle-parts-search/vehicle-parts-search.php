<?php
/**
 * Plugin Name: Vehicle Parts Search
 * Plugin URI:  https://example.com/vehicle-parts-search
 * Description: Ricerca ricambi veicoli per Marca, Modello e Anno. Usa lo shortcode [vehicle_parts_search] per inserire il form di ricerca.
 * Version:     1.0.0
 * Author:      Dev
 * Text Domain: vehicle-parts-search
 * Requires Plugins: woocommerce
 */

if ( ! defined( 'ABSPATH' ) ) {
    exit;
}

define( 'VPS_PLUGIN_DIR', plugin_dir_path( __FILE__ ) );
define( 'VPS_PLUGIN_URL', plugin_dir_url( __FILE__ ) );
define( 'VPS_VERSION', '1.0.0' );

require_once VPS_PLUGIN_DIR . 'includes/class-vehicle-data.php';

/* ------------------------------------------------------------------ */
/*  Admin Settings                                                     */
/* ------------------------------------------------------------------ */

add_action( 'admin_menu', 'vps_admin_menu' );
function vps_admin_menu() {
    add_options_page(
        'Vehicle Parts Search',
        'Vehicle Parts Search',
        'manage_options',
        'vehicle-parts-search',
        'vps_settings_page'
    );
}

add_action( 'admin_init', 'vps_register_settings' );
function vps_register_settings() {
    register_setting( 'vps_settings_group', 'vps_attr_marca', array(
        'default' => 'marca',
    ) );
    register_setting( 'vps_settings_group', 'vps_attr_modello', array(
        'default' => 'modello',
    ) );
    register_setting( 'vps_settings_group', 'vps_attr_anno', array(
        'default' => 'anno',
    ) );
}

function vps_settings_page() {
    ?>
    <div class="wrap">
        <h1>Vehicle Parts Search — Impostazioni</h1>
        <p>Configura i nomi degli attributi WooCommerce (slug) da usare per la ricerca.<br>
        Usa lo shortcode <code>[vehicle_parts_search]</code> per inserire il form nel tuo sito.</p>
        <form method="post" action="options.php">
            <?php settings_fields( 'vps_settings_group' ); ?>
            <table class="form-table">
                <tr>
                    <th scope="row"><label for="vps_attr_marca">Attributo Marca (slug)</label></th>
                    <td><input type="text" id="vps_attr_marca" name="vps_attr_marca"
                               value="<?php echo esc_attr( get_option( 'vps_attr_marca', 'marca' ) ); ?>"
                               class="regular-text"></td>
                </tr>
                <tr>
                    <th scope="row"><label for="vps_attr_modello">Attributo Modello (slug)</label></th>
                    <td><input type="text" id="vps_attr_modello" name="vps_attr_modello"
                               value="<?php echo esc_attr( get_option( 'vps_attr_modello', 'modello' ) ); ?>"
                               class="regular-text"></td>
                </tr>
                <tr>
                    <th scope="row"><label for="vps_attr_anno">Attributo Anno (slug)</label></th>
                    <td><input type="text" id="vps_attr_anno" name="vps_attr_anno"
                               value="<?php echo esc_attr( get_option( 'vps_attr_anno', 'anno' ) ); ?>"
                               class="regular-text"></td>
                </tr>
            </table>
            <?php submit_button( 'Salva Impostazioni' ); ?>
        </form>
    </div>
    <?php
}

/* ------------------------------------------------------------------ */
/*  Enqueue Assets                                                     */
/* ------------------------------------------------------------------ */

add_action( 'wp_enqueue_scripts', 'vps_enqueue_assets' );
function vps_enqueue_assets() {
    if ( ! is_singular() && ! is_page() ) {
        return;
    }

    global $post;
    if ( ! $post || ! has_shortcode( $post->post_content, 'vehicle_parts_search' ) ) {
        return;
    }

    wp_enqueue_style(
        'vps-style',
        VPS_PLUGIN_URL . 'assets/css/vehicle-search.css',
        array(),
        VPS_VERSION
    );

    wp_enqueue_script(
        'vps-script',
        VPS_PLUGIN_URL . 'assets/js/vehicle-search.js',
        array(),
        VPS_VERSION,
        true
    );

    wp_localize_script( 'vps-script', 'vpsAjax', array(
        'ajaxUrl'  => admin_url( 'admin-ajax.php' ),
        'nonce'    => wp_create_nonce( 'vps_search_nonce' ),
        'vehicles' => VPS_Vehicle_Data::get_all(),
        'i18n'     => array(
            'selectMarca'   => 'Seleziona Marca',
            'selectModello' => 'Seleziona Modello',
            'selectAnno'    => 'Seleziona Anno',
            'search'        => 'Cerca Ricambi',
            'searching'     => 'Ricerca in corso...',
            'noResults'     => 'Nessun articolo disponibile per il veicolo selezionato.',
            'resultsTitle'  => 'Ricambi trovati',
        ),
    ) );
}

/* ------------------------------------------------------------------ */
/*  Shortcode                                                          */
/* ------------------------------------------------------------------ */

add_shortcode( 'vehicle_parts_search', 'vps_shortcode' );
function vps_shortcode( $atts ) {
    ob_start();
    ?>
    <div id="vps-search-widget" class="vps-widget">
        <h3 class="vps-title">Cerca Ricambi per il tuo Veicolo</h3>
        <div class="vps-form">
            <div class="vps-field">
                <label for="vps-marca">Marca</label>
                <select id="vps-marca" name="marca">
                    <option value="">Seleziona Marca</option>
                </select>
            </div>
            <div class="vps-field">
                <label for="vps-modello">Modello</label>
                <select id="vps-modello" name="modello" disabled>
                    <option value="">Seleziona Modello</option>
                </select>
            </div>
            <div class="vps-field">
                <label for="vps-anno">Anno</label>
                <select id="vps-anno" name="anno" disabled>
                    <option value="">Seleziona Anno</option>
                </select>
            </div>
            <div class="vps-field vps-field-btn">
                <button id="vps-search-btn" type="button" disabled>Cerca Ricambi</button>
            </div>
        </div>
        <div id="vps-results" class="vps-results" style="display:none;"></div>
    </div>
    <?php
    return ob_get_clean();
}

/* ------------------------------------------------------------------ */
/*  AJAX Handler                                                       */
/* ------------------------------------------------------------------ */

add_action( 'wp_ajax_vps_search', 'vps_ajax_search' );
add_action( 'wp_ajax_nopriv_vps_search', 'vps_ajax_search' );

function vps_ajax_search() {
    check_ajax_referer( 'vps_search_nonce', 'nonce' );

    $marca   = sanitize_text_field( $_POST['marca'] ?? '' );
    $modello = sanitize_text_field( $_POST['modello'] ?? '' );
    $anno    = sanitize_text_field( $_POST['anno'] ?? '' );

    if ( ! $marca || ! $modello || ! $anno ) {
        wp_send_json_error( array( 'message' => 'Seleziona tutti i campi.' ) );
    }

    $attr_marca   = get_option( 'vps_attr_marca', 'marca' );
    $attr_modello = get_option( 'vps_attr_modello', 'modello' );
    $attr_anno    = get_option( 'vps_attr_anno', 'anno' );

    $tax_queries = array(
        'relation' => 'AND',
        array(
            'taxonomy' => 'pa_' . $attr_marca,
            'field'    => 'slug',
            'terms'    => sanitize_title( $marca ),
        ),
        array(
            'taxonomy' => 'pa_' . $attr_modello,
            'field'    => 'slug',
            'terms'    => sanitize_title( $modello ),
        ),
        array(
            'taxonomy' => 'pa_' . $attr_anno,
            'field'    => 'slug',
            'terms'    => sanitize_title( $anno ),
        ),
    );

    $args = array(
        'post_type'      => 'product',
        'post_status'    => 'publish',
        'posts_per_page' => 48,
        'tax_query'      => $tax_queries,
    );

    $query = new WP_Query( $args );

    if ( ! $query->have_posts() ) {
        wp_send_json_success( array(
            'found'    => 0,
            'products' => array(),
        ) );
    }

    $products = array();
    while ( $query->have_posts() ) {
        $query->the_post();
        $product = wc_get_product( get_the_ID() );
        if ( ! $product ) {
            continue;
        }

        $products[] = array(
            'id'        => $product->get_id(),
            'name'      => $product->get_name(),
            'price'     => $product->get_price_html(),
            'image'     => wp_get_attachment_image_url( $product->get_image_id(), 'woocommerce_thumbnail' ) ?: wc_placeholder_img_src( 'woocommerce_thumbnail' ),
            'permalink' => get_permalink( $product->get_id() ),
            'sku'       => $product->get_sku(),
        );
    }
    wp_reset_postdata();

    wp_send_json_success( array(
        'found'    => count( $products ),
        'products' => $products,
    ) );
}
