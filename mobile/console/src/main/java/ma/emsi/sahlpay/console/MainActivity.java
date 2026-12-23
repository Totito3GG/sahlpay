package ma.emsi.sahlpay.console;

import android.app.Activity;
import android.content.Intent;
import android.net.Uri;
import android.os.Bundle;
import android.webkit.WebResourceError;
import android.webkit.WebResourceRequest;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;

/**
 * SahlPay Console : ecran de connexion (assets/setup.html), puis le tableau de bord servi par l'API du PC
 * (http://<IP>:8000/dashboard) dans un WebView plein ecran.
 * Si le PC ne repond pas, on revient a l'ecran de connexion avec un message.
 */
public class MainActivity extends Activity {

    private static final String SETUP = "file:///android_asset/setup.html";
    private WebView web;

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);

        web = new WebView(this);
        web.setBackgroundColor(0xFFECEAF1);
        setContentView(web);

        WebSettings s = web.getSettings();
        s.setJavaScriptEnabled(true);
        s.setDomStorageEnabled(true);      // adresse du PC memorisee
        s.setAllowFileAccess(true);
        s.setTextZoom(100);

        web.setWebViewClient(new WebViewClient() {
            @Override
            public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                Uri uri = request.getUrl();
                String scheme = uri.getScheme();
                // le tableau de bord (http du PC) et l'ecran de connexion restent dans l'application
                if ("file".equals(scheme) || ("http".equals(scheme) && uri.getPort() == 8000)) {
                    return false;
                }
                startActivity(new Intent(Intent.ACTION_VIEW, uri));
                return true;
            }

            @Override
            public void onReceivedError(WebView view, WebResourceRequest request, WebResourceError error) {
                if (request.isForMainFrame() && !"file".equals(request.getUrl().getScheme())) {
                    view.loadUrl(SETUP + "?erreur=1");
                }
            }
        });

        if (savedInstanceState != null) {
            web.restoreState(savedInstanceState);
        } else {
            web.loadUrl(SETUP);
        }
    }

    @Override
    protected void onSaveInstanceState(Bundle outState) {
        super.onSaveInstanceState(outState);
        web.saveState(outState);
    }

    /** Retour : depuis le tableau de bord on revient a l'ecran de connexion, puis on quitte. */
    @Override
    public void onBackPressed() {
        String url = web.getUrl();
        if (url != null && !url.startsWith("file:")) {
            web.loadUrl(SETUP + "?modifier=1");
        } else {
            finish();
        }
    }
}
