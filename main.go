package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
)

// tokens is a counting semaphore used to
// enforce a limit of 20 concurrent requests.
var tokens = make(chan struct{}, 20)

var client = &http.Client{
	Transport: &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 20,
		IdleConnTimeout:     30 * time.Second,
	},
	Timeout: 15 * time.Second,
}

func crawl(pageUrl string) []string {
	fmt.Println("正在爬取:", pageUrl)
	tokens <- struct{}{} // acquire a token
	//resp, err := http.Get(pageUrl)
	req, err := http.NewRequest("GET", pageUrl, nil)
	if err != nil {
		log.Print(err)
		<-tokens // release the token
		return nil
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Linux; Android 4.4.2; AK888-902A Build/KVT49L) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/30.0.0.0 Mobile Safari/537.36")
	resp, err := client.Do(req)
	<-tokens // release the token

	if err != nil {
		fmt.Printf("无法获取 %s: %s\n", pageUrl, err)
		return []string{}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		fmt.Printf("获取 %s 失败: %s\n", pageUrl, resp.Status)
		return []string{}
	}

	// 读取响应体
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		fmt.Printf("读取响应体失败 %s: %s\n", pageUrl, err)
		return []string{}
	}
	body := string(bodyBytes)

	// 保存网页内容到文件
	savePage(pageUrl, bodyBytes)

	return extractLinks(pageUrl, body)
}

// savePage 将网页内容保存到文件
func savePage(pageUrl string, body []byte) {
	// 从 URL 生成文件名
	parsedUrl, err := url.Parse(pageUrl)
	if err != nil {
		fmt.Printf("无法解析 URL %s: %s\n", pageUrl, err)
		return
	}
	filename := strings.Replace(parsedUrl.Path, "/", "_", -1)
	if filename == "" {
		filename = "index"
	}
	if !strings.HasSuffix(filename, ".html") {
		filename += ".html"
	}

	// 确保 crawled_pages 目录存在
	dir := "crawled_pages" + "/" + parsedUrl.Host
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		os.Mkdir(dir, 0755)
	}

	filePath := filepath.Join(dir, filename)
	err = os.WriteFile(filePath, body, 0644)
	if err != nil {
		fmt.Printf("无法保存页面 %s: %s\n", pageUrl, err)
	} else {
		fmt.Printf("已保存页面: %s\n", filePath)
	}
}

// extract makes an HTTP GET request to the specified URL, parses
// the response as HTML, and returns the links in the document.
func extractLinks(pageUrl, body string) []string {
	base, err := url.Parse(pageUrl)
	if err != nil {
		log.Printf("解析基础URL失败: %v", err)
		return nil
	}

	doc, err := html.Parse(strings.NewReader(body))
	if err != nil {
		log.Printf("解析HTML失败: %v", err)
		return nil
	}

	var links []string
	visitNode := func(n *html.Node) {
		if n.Type == html.ElementNode && n.Data == "a" {
			for _, a := range n.Attr {
				if a.Key != "href" {
					continue
				}
				link, err := base.Parse(a.Val)
				if err != nil {
					continue // ignore bad URLs
				}
				links = append(links, link.String())
			}
		}
	}
	forEachNode(doc, visitNode, nil)
	return links
}

// forEachNode calls the functions pre and post for each node
// in the tree rooted at n. Both functions are optional.
// pre is called before the children are visited (preorder) and
// post is called after (postorder).
func forEachNode(n *html.Node, pre, post func(n *html.Node)) {
	if pre != nil {
		pre(n)
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		forEachNode(c, pre, post)
	}
	if post != nil {
		post(n)
	}
}

type workItem struct {
	links []string
	depth int
}

func main() {
	depth := flag.Int("depth", 2, "crawl depth")
	flag.Parse()

	worklist := make(chan workItem)
	var n int // number of pending sends to worklist

	// Start with the command-line arguments.
	n++
	go func() { worklist <- workItem{links: flag.Args(), depth: 0} }()

	// Crawl the web concurrently.
	seen := make(map[string]bool)
	var mu sync.Mutex

	for ; n > 0; n-- {
		item := <-worklist
		if item.depth >= *depth {
			continue
		}
		for _, link := range item.links {
			mu.Lock()
			if !seen[link] {
				seen[link] = true
				mu.Unlock()

				n++
				go func(link string, depth int) {
					foundLinks := crawl(link)
					if foundLinks != nil {
						worklist <- workItem{links: foundLinks, depth: depth + 1}
					}
				}(link, item.depth)
			} else {
				mu.Unlock()
			}
		}
	}
}
