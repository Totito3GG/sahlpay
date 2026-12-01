package ma.emsi.sahlpay;

import android.app.Activity;
import android.content.Intent;
import android.net.Uri;
import android.os.Bundle;
import android.webkit.WebResourceRequest;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;

/**
 * SahlPay Wallet : l'interface (assets/index.html) s'affiche dans un WebView plein ecran.
 * Les paiements sont envoyes en HTTP a l'API du PC, qui les publie dans Kafka.
 * Le solde et l'historique restent sur le telephone (localStorage).
 */
public class MainActivity extends Activity {

    private WebView web;

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);

        web = new WebView(this);
        web.setBackgroundColor(0xFFF2F3F5);
        setContentView(web);

        WebSettings s = web.getSettings();
        s.setJavaScriptEnabled(true);
        s.setDomStorageEnabled(true);      // solde, historique, adresse du serveur
        s.setAllowFileAccess(true);
        s.setTextZoom(100);                // la mise en page reste identique si la police systeme est agrandie

        web.setWebViewClient(new WebViewClient() {
            @Override
            public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                Uri uri = request.getUrl();
                if ("file".equals(uri.getScheme())) {
                    return false;
                }
                startActivity(new Intent(Intent.ACTION_VIEW, uri));
                return true;
            }
        });

        if (savedInstanceState != null) {
            web.restoreState(savedInstanceState);
        } else {
            web.loadUrl("file:///android_asset/index.html");
        }
    }

    @Override
    protected void onSaveInstanceState(Bundle outState) {
        super.onSaveInstanceState(outState);
        web.saveState(outState);
    }

    /**
     * Bouton retour : la page ferme d'abord la fenetre ouverte (paiement, detail) ou revient
     * a l'accueil ; l'application ne se ferme que depuis l'accueil.
     */
    @Override
    public void onBackPressed() {
        web.evaluateJavascript("window.sahlBack ? window.sahlBack() : false", value -> {
            if (!"true".equals(value)) {
                finish();
            }
        });
    }
}
